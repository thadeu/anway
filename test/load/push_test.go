// Package load runs a real server under the load of a web app that pushes one
// big job per request, as the atendesimples web service did (docs/dev/async-push.md):
// 50 requests per second, one job of about 100 KB each, and a worker that runs
// the jobs at the same time. It compares a sync push (the request waits for OK)
// with an async push (the request hands the job to a pusher that sends PUSHB).
package load

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/thadeu/anway/internal/testclient"
)

const (
	rate        = 50
	duration    = 4 * time.Second
	payloadSize = 75 * 1024
	producers   = 8
	workers     = 5
	queue       = "staging-high"
	batchSize   = 100
	linger      = 5 * time.Millisecond
)

type server struct {
	addr string
	api  string
}

type result struct {
	jobs     int
	waits    []time.Duration
	pushes   pushStats
	finished time.Duration
}

type pushStats struct {
	Commands int     `json:"commands"`
	Jobs     int     `json:"jobs"`
	Bulk     int     `json:"bulk"`
	P50Ms    float64 `json:"p50_ms"`
	P99Ms    float64 `json:"p99_ms"`
	AvgBytes int     `json:"avg_bytes"`
}

func TestBigJobsPerRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}

	binary := buildServer(t)
	payload := bigPayload(t)

	syncRun := run(t, startServer(t, binary), payload, pushSync)
	asyncRun := run(t, startServer(t, binary), payload, pushAsync)

	t.Logf("%d requests per second for %s, one job of %d KB each, %d workers running the jobs", rate, duration, len(payload)/1024, workers)
	t.Logf("%-6s %8s %12s %12s %10s %12s %12s", "push", "jobs", "wait p50", "wait p99", "commands", "server p50", "server p99")
	report(t, "sync", syncRun)
	report(t, "async", asyncRun)

	// At 50 per second a job comes every 20ms, after the linger, so each PUSHB
	// holds one job. The gain is the wait of the request, not fewer writes.

	for name, outcome := range map[string]result{"sync": syncRun, "async": asyncRun} {
		if outcome.pushes.Jobs != outcome.jobs {
			t.Errorf("%s: the server took %d jobs, want %d", name, outcome.pushes.Jobs, outcome.jobs)
		}
	}

	if got, sync := percentile(asyncRun.waits, 99), percentile(syncRun.waits, 50); got >= sync {
		t.Errorf("async: a request waited %s at p99, want less than the sync p50 (%s)", got, sync)
	}

}

// TestBurstGoesInBatches sends 1000 jobs at once, as many requests that end
// together do. The pusher must send them in a few PUSHB, not one write each.
func TestBurstGoesInBatches(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}

	srv := startServer(t, buildServer(t))
	jobs := pushAsync(t, srv.addr)
	payload := bigPayload(t)[:4096]
	started := time.Now()

	for n := range 1000 {
		jobs.push(newCallJob(n, payload))
	}

	handed := time.Since(started)

	if err := jobs.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	pushes := overview(t, srv.api).Pushes
	t.Logf("1000 jobs handed over in %s, sent in %d PUSHB, server p50 %.1fms", handed, pushes.Commands, pushes.P50Ms)

	if pushes.Jobs != 1000 {
		t.Errorf("the server took %d jobs, want 1000", pushes.Jobs)
	}

	if pushes.Commands > 20 {
		t.Errorf("%d commands for 1000 jobs, want at most 20", pushes.Commands)
	}
}

func report(t *testing.T, name string, outcome result) {
	t.Logf("%-6s %8d %12s %12s %10d %10.1fms %10.1fms",
		name,
		outcome.jobs,
		percentile(outcome.waits, 50).Round(10*time.Microsecond),
		percentile(outcome.waits, 99).Round(10*time.Microsecond),
		outcome.pushes.Commands,
		outcome.pushes.P50Ms,
		outcome.pushes.P99Ms,
	)
}

// pusher is the way a request hands its job to the server. It returns when the
// request may answer.
type pusher interface {
	push(job map[string]any) error
	close() error
}

func run(t *testing.T, srv server, payload string, open func(t *testing.T, addr string) pusher) result {
	t.Helper()

	stop := startWorkers(t, srv.addr)
	jobs := open(t, srv.addr)

	var (
		mu    sync.Mutex
		waits []time.Duration
		wg    sync.WaitGroup
	)

	ticker := time.NewTicker(time.Second / rate)
	defer ticker.Stop()

	deadline := time.After(duration)
	sent := 0

send:
	for {
		select {
		case <-deadline:
			break send
		case <-ticker.C:
			sent++
			wg.Add(1)

			go func(n int) {
				defer wg.Done()

				started := time.Now()
				err := jobs.push(newCallJob(n, payload))
				waited := time.Since(started)

				if err != nil {
					t.Errorf("push %d: %v", n, err)

					return
				}

				mu.Lock()
				waits = append(waits, waited)
				mu.Unlock()
			}(sent)
		}
	}

	wg.Wait()

	if err := jobs.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	started := time.Now()

	waitProcessed(t, srv.api, sent)
	stop()

	return result{jobs: sent, waits: waits, pushes: overview(t, srv.api).Pushes, finished: time.Since(started)}
}

// syncPusher is a pool of producer connections. A request takes one, sends
// PUSH, and waits for OK, as a web app does today.
type syncPusher struct {
	conns chan *testclient.Client
}

func pushSync(t *testing.T, addr string) pusher {
	pool := &syncPusher{conns: make(chan *testclient.Client, producers)}

	for range producers {
		pool.conns <- dial(t, addr, "")
	}

	return pool
}

func (p *syncPusher) push(job map[string]any) error {
	conn := <-p.conns
	defer func() { p.conns <- conn }()

	_, err := conn.Command("PUSH", job)

	return err
}

func (p *syncPusher) close() error {
	return nil
}

// asyncPusher is the contract of docs/dev/clients.md#async-push: the request
// puts the job in memory and returns; one goroutine sends PUSHB of up to
// batchSize jobs, or the jobs it has after linger.
type asyncPusher struct {
	jobs chan map[string]any
	done chan error
}

func pushAsync(t *testing.T, addr string) pusher {
	p := &asyncPusher{jobs: make(chan map[string]any, 10000), done: make(chan error, 1)}
	conn := dial(t, addr, "")

	go p.loop(conn)

	return p
}

func (p *asyncPusher) push(job map[string]any) error {
	p.jobs <- job

	return nil
}

func (p *asyncPusher) close() error {
	close(p.jobs)

	return <-p.done
}

func (p *asyncPusher) loop(conn *testclient.Client) {
	var batch []map[string]any

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}

		reply, err := conn.Command("PUSHB", batch)
		batch = batch[:0]

		if err != nil {
			return err
		}

		if reply != "{}" {
			return fmt.Errorf("refused: %s", reply)
		}

		return nil
	}

	for {
		job, open := <-p.jobs
		if !open {
			p.done <- flush()

			return
		}

		batch = append(batch, job)
		timer := time.NewTimer(linger)

	collect:
		for len(batch) < batchSize {
			select {
			case next, more := <-p.jobs:
				if !more {
					break collect
				}

				batch = append(batch, next)
			case <-timer.C:
				break collect
			}
		}

		timer.Stop()

		if err := flush(); err != nil {
			p.done <- err

			return
		}
	}
}

func newCallJob(n int, payload string) map[string]any {
	return map[string]any{
		"jid":     fmt.Sprintf("call-%06d", n),
		"jobtype": "EnqueueNewCallJob",
		"queue":   queue,
		"args": []any{map[string]any{
			"type": "new_call",
			"data": map[string]any{
				"call": map[string]any{"callid": fmt.Sprint(n), "ani": "5563984866338"},
				"xml":  payload,
			},
		}},
	}
}

// startWorkers fetches and acks the jobs, as the worker of the web app does
// on the same machine. It returns a function that stops them.
func startWorkers(t *testing.T, addr string) func() {
	t.Helper()

	quit := make(chan struct{})

	var wg sync.WaitGroup

	for n := range workers {
		conn := dial(t, addr, fmt.Sprintf("load-worker-%d", n))
		wg.Add(1)

		go func() {
			defer wg.Done()

			for {
				select {
				case <-quit:
					return
				default:
				}

				reply, err := conn.Command("FETCH", queue)
				if err != nil || reply == "" {
					continue
				}

				var fetched struct {
					JID string `json:"jid"`
				}

				if json.Unmarshal([]byte(reply), &fetched) == nil {
					conn.Command("ACK", map[string]string{"jid": fetched.JID})
				}
			}
		}()
	}

	return func() {
		close(quit)
		wg.Wait()
	}
}

type overviewReply struct {
	Totals struct {
		Processed int `json:"processed"`
	} `json:"totals"`
	Pushes pushStats `json:"pushes"`
}

func overview(t *testing.T, api string) overviewReply {
	t.Helper()

	response, err := http.Get("http://" + api + "/api/v1/overview")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	var reply overviewReply

	if err := json.NewDecoder(response.Body).Decode(&reply); err != nil {
		t.Fatal(err)
	}

	return reply
}

func waitProcessed(t *testing.T, api string, want int) {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)

	for time.Now().Before(deadline) {
		if overview(t, api).Totals.Processed >= want {
			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("the workers did not run %d jobs in 30s", want)
}

func percentile(values []time.Duration, p int) time.Duration {
	if len(values) == 0 {
		return 0
	}

	sorted := slices.Clone(values)
	slices.Sort(sorted)

	return sorted[min(len(sorted)-1, len(sorted)*p/100)]
}

// bigPayload is random bytes in base64, as a deflated document is: it does not
// compress, so the server stores all of it.
func bigPayload(t *testing.T) string {
	raw := make([]byte, payloadSize)

	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}

	return base64.StdEncoding.EncodeToString(raw)
}

func dial(t *testing.T, addr, wid string) *testclient.Client {
	t.Helper()

	conn, err := testclient.Dial(addr, wid, "")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { conn.Close() })

	return conn
}

func buildServer(t *testing.T) string {
	t.Helper()

	binary := filepath.Join(t.TempDir(), "server")

	build := exec.Command("go", "build", "-o", binary, "github.com/thadeu/anway/cmd/server")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build failed: %s", output)
	}

	return binary
}

func startServer(t *testing.T, binary string) server {
	t.Helper()

	srv := server{addr: freeAddr(t), api: freeAddr(t)}

	cmd := exec.Command(binary)
	cmd.Env = append(os.Environ(), "ANWAY_ADDR="+srv.addr, "ANWAY_API_ADDR="+srv.api, "ANWAY_DATA_DIR="+t.TempDir())

	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})

	for range 100 {
		conn, err := net.Dial("tcp", srv.api)
		if err == nil {
			conn.Close()

			return srv
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("server did not start")

	return srv
}

func freeAddr(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	return listener.Addr().String()
}
