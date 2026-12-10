package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thadeu/anway/internal/cron"
	"github.com/thadeu/anway/internal/httpapi"
	"github.com/thadeu/anway/internal/job"
	"github.com/thadeu/anway/internal/manager"
	"github.com/thadeu/anway/internal/storage"
)

const token = "secret"

type fixture struct {
	t       *testing.T
	manager *manager.Manager
	server  *httptest.Server
}

func start(t *testing.T) *fixture {
	t.Helper()

	store, err := storage.OpenBolt(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	jobs := manager.New(store)
	handler := httpapi.Handler(jobs, httpapi.Options{Token: token, Version: "test", Started: time.Now()})
	server := httptest.NewServer(handler)

	t.Cleanup(func() {
		server.Close()
		store.Close()
	})

	return &fixture{t: t, manager: jobs, server: server}
}

func (f *fixture) call(method, path string, body any, out any) int {
	f.t.Helper()

	var reader io.Reader

	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			f.t.Fatal(err)
		}

		reader = bytes.NewReader(raw)
	}

	request, err := http.NewRequest(method, f.server.URL+path, reader)
	if err != nil {
		f.t.Fatal(err)
	}

	request.Header.Set("Authorization", "Bearer "+token)

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		f.t.Fatal(err)
	}
	defer response.Body.Close()

	if out != nil {
		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			f.t.Fatal(err)
		}
	}

	return response.StatusCode
}

func (f *fixture) push(jid, jobType, queue string, at time.Time) {
	f.t.Helper()

	pushed := &job.Job{JID: jid, Type: jobType, Args: json.RawMessage(`[1]`), Queue: queue}

	if !at.IsZero() {
		pushed.At = at.UTC().Format(time.RFC3339)
	}

	if err := f.manager.Push(pushed); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) failJob(jobType, message string) string {
	f.t.Helper()

	jid := fmt.Sprintf("%s-%d", jobType, time.Now().UnixNano())

	f.push(jid, jobType, "default", time.Time{})

	if _, err := f.manager.Fetch(f.t.Context(), []string{"default"}, "w1"); err != nil {
		f.t.Fatal(err)
	}

	report := manager.FailReport{JID: jid, ErrType: "Timeout", Message: message}

	if err := f.manager.Fail(report); err != nil {
		f.t.Fatal(err)
	}

	return jid
}

func TestHealthNeedsNoTokenAndAPIDoes(t *testing.T) {
	f := start(t)

	response, err := http.Get(f.server.URL + "/healthz")
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("health failed: %v %v", response, err)
	}

	response, err = http.Get(f.server.URL + "/api/v1/overview")
	if err != nil || response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("the API must need the token: %v %v", response, err)
	}
}

func TestOverviewAndMetrics(t *testing.T) {
	f := start(t)

	f.push("a", "x", "default", time.Time{})
	f.push("b", "x", "default", time.Time{})
	f.push("c", "x", "default", time.Now().Add(time.Hour))

	fetched, err := f.manager.Fetch(t.Context(), []string{"default"}, "w1")
	if err != nil || fetched == nil {
		t.Fatalf("fetch failed: %v", err)
	}

	if err := f.manager.Ack(fetched.JID); err != nil {
		t.Fatal(err)
	}

	var overview struct {
		States map[string]int `json:"states"`
		Totals map[string]int `json:"totals"`
	}

	f.call("GET", "/api/v1/overview", nil, &overview)

	if overview.States["waiting"] != 1 || overview.States["scheduled"] != 1 || overview.Totals["processed"] != 1 {
		t.Fatalf("unexpected overview: %+v", overview)
	}

	var metrics struct {
		Points []manager.Point `json:"points"`
	}

	f.call("GET", "/api/v1/metrics?range=15m", nil, &metrics)

	if len(metrics.Points) != 15 || metrics.Points[14].Done != 1 {
		t.Fatalf("unexpected metrics: %+v", metrics.Points)
	}

	if status := f.call("GET", "/api/v1/metrics?range=90d", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("unexpected status: %d", status)
	}

	until := time.Now().UTC()
	from := until.Add(-10 * time.Minute)

	var window struct {
		Range  string          `json:"range"`
		Points []manager.Point `json:"points"`
	}

	f.call("GET", "/api/v1/metrics?from="+from.Format(time.RFC3339)+"&until="+until.Format(time.RFC3339), nil, &window)

	if window.Range != "custom" || len(window.Points) != 11 || window.Points[10].Done != 1 {
		t.Fatalf("unexpected window: %+v", window)
	}

	for _, bad := range []string{"from=x&until=y", "from=" + until.Format(time.RFC3339) + "&until=" + from.Format(time.RFC3339), "from=2000-01-01T00:00:00Z&until=2026-01-01T00:00:00Z"} {
		if status := f.call("GET", "/api/v1/metrics?"+bad, nil, nil); status != http.StatusBadRequest {
			t.Fatalf("a bad window must fail: %s %d", bad, status)
		}
	}
}

func TestQueuesPauseResumeClear(t *testing.T) {
	f := start(t)

	f.push("a", "x", "mail", time.Time{})
	f.push("b", "x", "mail", time.Time{})

	if status := f.call("POST", "/api/v1/queues/mail/pause", nil, nil); status != http.StatusOK {
		t.Fatalf("unexpected status: %d", status)
	}

	var queues struct {
		Queues []struct {
			Name          string `json:"name"`
			Paused        bool   `json:"paused"`
			Size          int    `json:"size"`
			OldestSeconds *int   `json:"oldest_seconds"`
		} `json:"queues"`
	}

	f.call("GET", "/api/v1/queues", nil, &queues)

	if len(queues.Queues) != 1 || !queues.Queues[0].Paused || queues.Queues[0].Size != 2 || queues.Queues[0].OldestSeconds == nil {
		t.Fatalf("unexpected queues: %+v", queues)
	}

	var cleared struct {
		Deleted int `json:"deleted"`
	}

	f.call("DELETE", "/api/v1/queues/mail/jobs", nil, &cleared)
	f.call("GET", "/api/v1/queues", nil, &queues)

	if cleared.Deleted != 2 || queues.Queues[0].Size != 0 || !queues.Queues[0].Paused {
		t.Fatalf("clear must keep the paused state: %+v %+v", cleared, queues)
	}

	f.call("POST", "/api/v1/queues/mail/resume", nil, nil)
	f.call("GET", "/api/v1/queues", nil, &queues)

	if queues.Queues[0].Paused {
		t.Fatal("resume failed")
	}

	if status := f.call("POST", "/api/v1/queues/bad%20name/pause", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("unexpected status: %d", status)
	}
}

func TestRemoveQueue(t *testing.T) {
	f := start(t)

	f.push("a", "x", "old", time.Time{})
	f.push("b", "x", "old", time.Time{})
	f.push("c", "x", "kept", time.Time{})
	f.push("d", "x", "old", time.Now().Add(time.Hour))

	var removed struct {
		Removed string `json:"removed"`
		Deleted int    `json:"deleted"`
	}

	if status := f.call("DELETE", "/api/v1/queues/old", nil, &removed); status != http.StatusOK {
		t.Fatalf("unexpected status: %d", status)
	}

	if removed.Removed != "old" || removed.Deleted != 2 {
		t.Fatalf("unexpected answer: %+v", removed)
	}

	var queues struct {
		Queues []struct {
			Name string `json:"name"`
		} `json:"queues"`
	}

	f.call("GET", "/api/v1/queues", nil, &queues)

	if len(queues.Queues) != 1 || queues.Queues[0].Name != "kept" {
		t.Fatalf("only the old queue must go: %+v", queues)
	}

	if _, found, _ := f.manager.Job("d"); !found {
		t.Fatal("a scheduled job of the queue must stay")
	}

	if status := f.call("DELETE", "/api/v1/queues/old", nil, nil); status != http.StatusNotFound {
		t.Fatalf("unexpected status for an unknown queue: %d", status)
	}

	if status := f.call("DELETE", "/api/v1/queues/bad%20name", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("unexpected status for a bad name: %d", status)
	}
}

func TestRemoveEmptyQueue(t *testing.T) {
	f := start(t)

	f.push("a", "x", "empty", time.Time{})

	if _, err := f.manager.ClearQueue("empty"); err != nil {
		t.Fatal(err)
	}

	var removed struct {
		Deleted int `json:"deleted"`
	}

	if status := f.call("DELETE", "/api/v1/queues/empty", nil, &removed); status != http.StatusOK || removed.Deleted != 0 {
		t.Fatalf("unexpected answer: %d %+v", status, removed)
	}
}

func TestRemoveQueueThatAWorkerReads(t *testing.T) {
	f := start(t)

	f.push("a", "x", "mail", time.Time{})
	f.manager.Register(manager.WorkerInfo{WID: "w1", Hostname: "mta-1", Concurrency: 5, Queues: []string{"mail"}})

	var conflict struct {
		Workers []string `json:"workers"`
	}

	if status := f.call("DELETE", "/api/v1/queues/mail", nil, &conflict); status != http.StatusConflict {
		t.Fatalf("unexpected status: %d", status)
	}

	if len(conflict.Workers) != 1 || conflict.Workers[0] != "w1" {
		t.Fatalf("the answer must name the worker: %+v", conflict)
	}

	if status := f.call("DELETE", "/api/v1/queues/mail?force=true", nil, nil); status != http.StatusOK {
		t.Fatalf("force must remove the queue: %d", status)
	}
}

func TestJobsPagesWithCursor(t *testing.T) {
	f := start(t)
	at := time.Now().Add(time.Hour)

	for i := range 120 {
		f.push(fmt.Sprintf("j%03d", i), "x", "default", at.Add(time.Duration(i)*time.Second))
	}

	seen := map[string]bool{}
	cursor := ""
	pages := 0
	returned := 0

	for {
		var page struct {
			Jobs []struct {
				JID string `json:"jid"`
			} `json:"jobs"`
			Next string `json:"next_cursor"`
		}

		f.call("GET", "/api/v1/jobs?set=scheduled&limit=50&cursor="+cursor, nil, &page)

		for _, entry := range page.Jobs {
			seen[entry.JID] = true
			returned++
		}

		pages++
		cursor = page.Next

		if cursor == "" {
			break
		}
	}

	if len(seen) != 120 || returned != 120 || pages != 3 {
		t.Fatalf("unexpected paging: %d jobs, %d returned, %d pages", len(seen), returned, pages)
	}

	if status := f.call("GET", "/api/v1/jobs?set=nope", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("unexpected status: %d", status)
	}
}

func TestRunningAndWaitingJobsWithFilters(t *testing.T) {
	f := start(t)

	for i := range 6 {
		jobType := "mail.deliver"

		if i%2 == 1 {
			jobType = "report.build"
		}

		f.push(fmt.Sprintf("j%d", i), jobType, "default", time.Time{})
	}

	before := time.Now().Add(-time.Second)

	for _, wid := range []string{"w1", "w1", "w2"} {
		if _, err := f.manager.Fetch(t.Context(), []string{"default"}, wid); err != nil {
			t.Fatal(err)
		}
	}

	type page struct {
		Jobs []struct {
			JID        string     `json:"jid"`
			JobType    string     `json:"jobtype"`
			Worker     string     `json:"worker"`
			EnqueuedAt string     `json:"enqueued_at"`
			StartedAt  *time.Time `json:"started_at"`
		} `json:"jobs"`
		Next string `json:"next_cursor"`
	}

	var running page

	f.call("GET", "/api/v1/jobs?set=working&worker=w1", nil, &running)

	if len(running.Jobs) != 2 || running.Next != "" {
		t.Fatalf("unexpected running jobs: %+v", running)
	}

	for _, entry := range running.Jobs {
		if entry.Worker != "w1" || entry.StartedAt == nil || entry.StartedAt.Before(before) || entry.StartedAt.After(time.Now()) {
			t.Fatalf("a running job needs its worker and start time: %+v", entry)
		}
	}

	var waiting page

	f.call("GET", "/api/v1/jobs?set=queue:default&jobtype=report&limit=1", nil, &waiting)

	if len(waiting.Jobs) != 1 || waiting.Jobs[0].JobType != "report.build" || waiting.Jobs[0].EnqueuedAt == "" || waiting.Next == "" {
		t.Fatalf("unexpected waiting page: %+v", waiting)
	}

	f.call("GET", "/api/v1/jobs?set=queue:default&jobtype=report&limit=1&cursor="+waiting.Next, nil, &waiting)

	if len(waiting.Jobs) != 1 || waiting.Jobs[0].JobType != "report.build" || waiting.Next != "" {
		t.Fatalf("unexpected second waiting page: %+v", waiting)
	}

	wrapped := &job.Job{JID: "aj1", Type: "ActiveJob", Args: json.RawMessage(`[{}]`), Queue: "default", Custom: json.RawMessage(`{"wrapped":"PublishProductJob"}`)}

	if err := f.manager.Push(wrapped); err != nil {
		t.Fatal(err)
	}

	var byClass page

	f.call("GET", "/api/v1/jobs?set=queue:default&jobtype=Publish", nil, &byClass)

	if len(byClass.Jobs) != 1 || byClass.Jobs[0].JID != "aj1" {
		t.Fatalf("the filter must match the wrapped class: %+v", byClass)
	}

	var none page

	f.call("GET", "/api/v1/jobs?set=queue:default&queue=other", nil, &none)

	if len(none.Jobs) != 0 || none.Next != "" {
		t.Fatalf("the queue filter must match no job: %+v", none)
	}
}

func TestWaitingJobsOfAllQueuesOldestFirst(t *testing.T) {
	f := start(t)

	order := []struct{ jid, queue, jobType string }{
		{"w1", "beta", "mail.send"},
		{"w2", "alpha", "report.build"},
		{"w3", "beta", "mail.send"},
		{"w4", "gamma", "mail.send"},
		{"w5", "alpha", "mail.send"},
	}

	for _, entry := range order {
		f.push(entry.jid, entry.jobType, entry.queue, time.Time{})
		time.Sleep(2 * time.Millisecond)
	}

	type page struct {
		Jobs []struct {
			JID string `json:"jid"`
		} `json:"jobs"`
		Next string `json:"next_cursor"`
	}

	var seen []string

	cursor := ""

	for pages := 0; ; pages++ {
		var current page

		f.call("GET", "/api/v1/jobs?set=waiting&limit=2&cursor="+cursor, nil, &current)

		for _, entry := range current.Jobs {
			seen = append(seen, entry.JID)
		}

		cursor = current.Next

		if cursor == "" || pages > 5 {
			break
		}
	}

	if fmt.Sprint(seen) != "[w1 w2 w3 w4 w5]" {
		t.Fatalf("the waiting jobs must be oldest first across queues: %v", seen)
	}

	var filtered page

	f.call("GET", "/api/v1/jobs?set=waiting&jobtype=mail&queue=alpha", nil, &filtered)

	if len(filtered.Jobs) != 1 || filtered.Jobs[0].JID != "w5" {
		t.Fatalf("unexpected filtered jobs: %+v", filtered)
	}

	if status := f.call("GET", "/api/v1/jobs?set=waiting&cursor=bad", nil, nil); status != http.StatusBadRequest {
		t.Fatalf("a bad cursor must fail: %d", status)
	}
}

func TestKillRunningJobs(t *testing.T) {
	f := start(t)

	f.push("a1", "video.encode", "media", time.Time{})
	f.push("a2", "video.encode", "media", time.Time{})
	f.push("a3", "report.build", "media", time.Time{})
	f.push("b1", "mail.send", "mail", time.Time{})

	for _, step := range []struct{ queue, wid string }{{"media", "w1"}, {"media", "w1"}, {"media", "w2"}, {"mail", "w2"}} {
		if _, err := f.manager.Fetch(t.Context(), []string{step.queue}, step.wid); err != nil {
			t.Fatal(err)
		}
	}

	var result struct {
		Changed int `json:"changed"`
	}

	if status := f.call("POST", "/api/v1/jobs/actions", map[string]any{"action": "requeue", "set": "working", "all": true}, nil); status != http.StatusBadRequest {
		t.Fatalf("running jobs must accept only kill: %d", status)
	}

	f.call("POST", "/api/v1/jobs/actions", map[string]any{"action": "kill", "set": "working", "jids": []string{"b1"}}, &result)

	if result.Changed != 1 {
		t.Fatalf("unexpected kill by jid: %+v", result)
	}

	f.call("POST", "/api/v1/jobs/actions", map[string]any{"action": "kill", "set": "working", "all": true, "queue": "media", "jobtype": "video"}, &result)

	if result.Changed != 2 {
		t.Fatalf("the filter must limit kill all: %+v", result)
	}

	var dead struct {
		Jobs []struct {
			JID     string       `json:"jid"`
			Worker  string       `json:"worker"`
			Failure *job.Failure `json:"failure"`
		} `json:"jobs"`
	}

	f.call("GET", "/api/v1/jobs?set=dead", nil, &dead)

	if len(dead.Jobs) != 3 {
		t.Fatalf("unexpected dead jobs: %+v", dead)
	}

	for _, entry := range dead.Jobs {
		if entry.Failure == nil || entry.Failure.ErrType != "Killed" || entry.Worker != "" {
			t.Fatalf("a killed job needs a failure and no worker: %+v", entry)
		}
	}

	var overview struct {
		States map[string]int `json:"states"`
	}

	f.call("GET", "/api/v1/overview", nil, &overview)

	if overview.States["working"] != 1 || overview.States["dead"] != 3 {
		t.Fatalf("unexpected states: %+v", overview.States)
	}

	if err := f.manager.Ack("a1"); !errors.Is(err, storage.ErrNotReserved) {
		t.Fatalf("the worker ACK must fail after a kill: %v", err)
	}

	if err := f.manager.Ack("a3"); err != nil {
		t.Fatalf("a job that the filter skipped must still run: %v", err)
	}
}

func TestGroupsAndGroupActions(t *testing.T) {
	f := start(t)

	f.failJob("mail.deliver", "dial tcp 10.0.0.1:25: timeout after 30s")
	f.failJob("mail.deliver", "dial tcp 10.0.0.9:25: timeout after 31s")
	f.failJob("report", "disk full")

	var groups struct {
		Groups []struct {
			Group string `json:"group"`
			Count int    `json:"count"`
		} `json:"groups"`
	}

	f.call("GET", "/api/v1/jobs/groups?set=retries", nil, &groups)

	if len(groups.Groups) != 2 || groups.Groups[0].Count != 2 {
		t.Fatalf("numbers must not split a group: %+v", groups)
	}

	var result struct {
		Changed int `json:"changed"`
	}

	body := map[string]any{"action": "kill", "set": "retries", "group": groups.Groups[0].Group}

	f.call("POST", "/api/v1/jobs/actions", body, &result)

	if result.Changed != 2 {
		t.Fatalf("unexpected result: %+v", result)
	}

	if status := f.call("POST", "/api/v1/jobs/actions", map[string]any{"action": "discard", "set": "retries"}, nil); status != http.StatusBadRequest {
		t.Fatalf("an action without a target must fail: %d", status)
	}
}

func TestEnqueue(t *testing.T) {
	f := start(t)
	body := map[string]any{"jobtype": "x", "args": []any{1}, "custom": map[string]any{"unique_for": 60}}

	var created struct {
		JID string `json:"jid"`
	}

	if status := f.call("POST", "/api/v1/jobs", body, &created); status != http.StatusCreated || created.JID == "" {
		t.Fatalf("unexpected result: %d %+v", status, created)
	}

	if status := f.call("POST", "/api/v1/jobs", body, nil); status != http.StatusConflict {
		t.Fatalf("a duplicate unique job must conflict: %d", status)
	}

	if status := f.call("POST", "/api/v1/jobs", map[string]any{"args": []any{}}, nil); status != http.StatusBadRequest {
		t.Fatalf("a job without a type must fail: %d", status)
	}
}

func TestWorkersShowConcurrencyAndBusy(t *testing.T) {
	f := start(t)

	f.manager.Register(manager.WorkerInfo{WID: "w1", Hostname: "mta-1", Labels: []string{"go"}, Concurrency: 200, Tag: "shop", Name: "Mailer", Queues: []string{"mailers", "default"}})
	f.push("a", "x", "default", time.Time{})

	if _, err := f.manager.Fetch(t.Context(), []string{"default"}, "w1"); err != nil {
		t.Fatal(err)
	}

	var workers struct {
		Workers []map[string]any `json:"workers"`
	}

	f.call("GET", "/api/v1/workers", nil, &workers)

	if len(workers.Workers) != 1 || workers.Workers[0]["concurrency"] != float64(200) || workers.Workers[0]["busy"] != float64(1) {
		t.Fatalf("unexpected workers: %+v", workers)
	}

	if workers.Workers[0]["tag"] != "shop" || fmt.Sprint(workers.Workers[0]["queues"]) != "[mailers default]" || workers.Workers[0]["started_seconds"] == nil {
		t.Fatalf("a worker needs its tag, queues, and start: %+v", workers.Workers[0])
	}

	if workers.Workers[0]["name"] != "Mailer" {
		t.Fatalf("a worker needs its name: %+v", workers.Workers[0])
	}

	var overview struct {
		Threads map[string]int `json:"threads"`
	}

	f.call("GET", "/api/v1/overview", nil, &overview)

	if overview.Threads["busy"] != 1 || overview.Threads["total"] != 200 || overview.Threads["max"] != 200 {
		t.Fatalf("unexpected threads: %+v", overview.Threads)
	}

	f.manager.Register(manager.WorkerInfo{WID: "w2", Hostname: "mta-2", Concurrency: 5, Autoscale: &manager.Autoscale{Max: 30}})
	f.call("GET", "/api/v1/overview", nil, &overview)

	if overview.Threads["total"] != 205 || overview.Threads["max"] != 230 {
		t.Fatalf("max must add the autoscale max of a worker, not its count: %+v", overview.Threads)
	}
}

func TestScaleWorkerSetsThreadsAndAutoscale(t *testing.T) {
	f := start(t)

	f.manager.Register(manager.WorkerInfo{WID: "old", Concurrency: 5})
	f.manager.Register(manager.WorkerInfo{WID: "w1", Hostname: "mac", Tag: "shop", Concurrency: 5})
	f.manager.Beat("w1", "", 5)

	if status := f.call("PATCH", "/api/v1/workers/nobody", map[string]any{"concurrency": 3}, nil); status != http.StatusNotFound {
		t.Fatalf("an unknown worker must be 404: %d", status)
	}

	if status := f.call("PATCH", "/api/v1/workers/old", map[string]any{"concurrency": 3}, nil); status != http.StatusConflict {
		t.Fatalf("a worker that does not report its threads must be 409: %d", status)
	}

	if status := f.call("PATCH", "/api/v1/workers/w1", map[string]any{"concurrency": 0}, nil); status != http.StatusBadRequest {
		t.Fatalf("0 threads must be 400: %d", status)
	}

	var worker map[string]any

	if status := f.call("PATCH", "/api/v1/workers/w1", map[string]any{"concurrency": 12}, &worker); status != http.StatusOK || worker["wanted"] != float64(12) || worker["concurrency"] != float64(5) {
		t.Fatalf("the reply must show the wanted count: %d %+v", status, worker)
	}

	f.call("PATCH", "/api/v1/workers/w1", map[string]any{"autoscale": map[string]int{"max": 30}}, &worker)

	if fmt.Sprint(worker["autoscale"]) != "map[max:30 min:5]" || worker["scalable"] != true {
		t.Fatalf("autoscale must start at the start count: %+v", worker)
	}

	if status := f.call("PATCH", "/api/v1/workers/w1", map[string]any{"autoscale": map[string]int{"max": 2}}, nil); status != http.StatusBadRequest {
		t.Fatalf("max under min must be 400: %d", status)
	}

	if status := f.call("PATCH", "/api/v1/workers/w1", map[string]any{"autoscale": false, "concurrency": 2000}, nil); status != http.StatusBadRequest {
		t.Fatalf("a bad count must be 400: %d", status)
	}

	f.call("GET", "/api/v1/workers", nil, nil)

	if f.manager.Workers()[1].Autoscale == nil {
		t.Fatal("a refused change must not turn autoscale off")
	}

	if worker := f.manager.Workers()[1]; !worker.Saved {
		t.Fatal("a change for a named worker must be saved")
	}

	if status := f.call("PATCH", "/api/v1/workers/w1", map[string]any{"reset": true, "concurrency": 3}, nil); status != http.StatusBadRequest {
		t.Fatalf("a reset with a change must be 400: %d", status)
	}

	f.call("PATCH", "/api/v1/workers/w1", map[string]any{"reset": true}, &worker)

	if worker["saved"] != false {
		t.Fatalf("a reset must drop the saved setting: %+v", worker)
	}

	f.call("PATCH", "/api/v1/workers/w1", map[string]any{"autoscale": false}, &worker)

	if worker["autoscale"] != nil {
		t.Fatalf("false must turn autoscale off: %+v", worker)
	}
}

func TestTopicsListSubscriptionsAndTheirWorkers(t *testing.T) {
	f := start(t)

	for _, subscription := range []manager.SubscribeRequest{
		{Topic: "chat.message", Queue: "push", JobType: "chat.notify"},
		{Topic: "chat.message", Queue: "realtime", JobType: "chat.broadcast"},
		{Topic: "audit", Queue: "lonely", JobType: "audit.log"},
	} {
		if err := f.manager.Subscribe(subscription); err != nil {
			t.Fatal(err)
		}
	}

	f.manager.Register(manager.WorkerInfo{WID: "ruby", Hostname: "mac", PID: 7, Tag: "shop", Name: "Push", Queues: []string{"push"}})
	f.manager.Register(manager.WorkerInfo{WID: "go", Hostname: "box", PID: 9})

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	f.manager.Fetch(ctx, []string{"realtime"}, "go")

	var listed struct {
		Topics []struct {
			Name          string `json:"name"`
			Subscriptions []struct {
				Queue   string           `json:"queue"`
				JobType string           `json:"jobtype"`
				Workers []map[string]any `json:"workers"`
			} `json:"subscriptions"`
		} `json:"topics"`
	}

	f.call("GET", "/api/v1/topics", nil, &listed)

	if len(listed.Topics) != 2 || listed.Topics[0].Name != "audit" || listed.Topics[1].Name != "chat.message" {
		t.Fatalf("topics must be listed by name: %+v", listed)
	}

	audit := listed.Topics[0].Subscriptions
	chat := listed.Topics[1].Subscriptions

	if len(audit) != 1 || len(audit[0].Workers) != 0 {
		t.Fatalf("a subscription that no worker fetches from must have no workers: %+v", audit)
	}

	if len(chat) != 2 || chat[0].Queue != "push" || len(chat[0].Workers) != 1 || chat[0].Workers[0]["tag"] != "shop" || chat[0].Workers[0]["name"] != "Push" {
		t.Fatalf("a worker with the queue in HELLO must show: %+v", chat)
	}

	if chat[1].Queue != "realtime" || len(chat[1].Workers) != 1 || chat[1].Workers[0]["hostname"] != "box" {
		t.Fatalf("a worker that fetches from the queue must show, also without queues in HELLO: %+v", chat)
	}
}

func TestSchedulesAndBatches(t *testing.T) {
	f := start(t)

	f.manager.SetThrottles(map[string]storage.Throttle{"mail": {Concurrency: 4, Timeout: time.Minute}})

	var schedules struct {
		Throttles []map[string]any `json:"throttles"`
	}

	f.call("GET", "/api/v1/schedules", nil, &schedules)

	if len(schedules.Throttles) != 1 || schedules.Throttles[0]["concurrency"] != float64(4) {
		t.Fatalf("unexpected schedules: %+v", schedules)
	}

	callback := &job.Job{JID: "cb", Type: "done", Args: json.RawMessage(`[]`)}

	if _, err := f.manager.BatchNew(storage.BatchDefinition{Success: callback}); err != nil {
		t.Fatal(err)
	}

	var batches struct {
		Batches []map[string]any `json:"batches"`
	}

	f.call("GET", "/api/v1/batches", nil, &batches)

	if len(batches.Batches) != 1 || batches.Batches[0]["committed"] != false {
		t.Fatalf("unexpected batches: %+v", batches)
	}
}

type oneJob struct {
	Set string `json:"set"`
	Job struct {
		JID       string       `json:"jid"`
		State     string       `json:"state"`
		Worker    string       `json:"worker"`
		At        *time.Time   `json:"at"`
		StartedAt *time.Time   `json:"started_at"`
		Failure   *job.Failure `json:"failure"`
	} `json:"job"`
}

func TestJobByJIDInEachSet(t *testing.T) {
	f := start(t)

	f.push("wait-1", "mail.send", "default", time.Time{})
	f.push("later-1", "mail.send", "default", time.Now().Add(time.Hour))

	var got oneJob

	if status := f.call("GET", "/api/v1/jobs/wait-1", nil, &got); status != http.StatusOK || got.Set != "waiting" || got.Job.JID != "wait-1" {
		t.Fatalf("waiting job: %d %+v", status, got)
	}

	if f.call("GET", "/api/v1/jobs/later-1", nil, &got); got.Set != "scheduled" || got.Job.At == nil {
		t.Fatalf("scheduled job: %+v", got)
	}

	if _, err := f.manager.Fetch(t.Context(), []string{"default"}, "w1"); err != nil {
		t.Fatal(err)
	}

	if f.call("GET", "/api/v1/jobs/wait-1", nil, &got); got.Set != "working" || got.Job.Worker != "w1" || got.Job.StartedAt == nil {
		t.Fatalf("working job: %+v", got)
	}

	jid := f.failJob("report.build", "boom")

	if f.call("GET", "/api/v1/jobs/"+jid, nil, &got); got.Set != "retries" || got.Job.Failure == nil || got.Job.Failure.Message != "boom" {
		t.Fatalf("retried job: %+v", got)
	}
}

func TestJobByJIDNotFound(t *testing.T) {
	f := start(t)

	var body map[string]string

	if status := f.call("GET", "/api/v1/jobs/missing", nil, &body); status != http.StatusNotFound || body["error"] != "not found" {
		t.Fatalf("missing job: %d %v", status, body)
	}

	f.push("done-1", "mail.send", "default", time.Time{})

	if _, err := f.manager.Fetch(t.Context(), []string{"default"}, "w1"); err != nil {
		t.Fatal(err)
	}

	if err := f.manager.Ack("done-1"); err != nil {
		t.Fatal(err)
	}

	if status := f.call("GET", "/api/v1/jobs/done-1", nil, nil); status != http.StatusNotFound {
		t.Fatalf("a finished job is not kept: %d", status)
	}

	if status := f.call("GET", "/api/v1/jobs/groups?set=retries", nil, nil); status != http.StatusOK {
		t.Fatalf("groups must still route: %d", status)
	}
}

func TestFailureKeepsTheBacktraceByDefault(t *testing.T) {
	f := start(t)

	lines := make([]string, 40)

	for i := range lines {
		lines[i] = fmt.Sprintf("app/jobs/x.rb:%d", i)
	}

	cases := []struct {
		backtrace int
		want      int
	}{{0, job.DefaultBacktrace}, {5, 5}, {-1, 0}}

	for _, c := range cases {
		jid := fmt.Sprintf("bt-%d", c.backtrace)

		if err := f.manager.Push(&job.Job{JID: jid, Type: "x", Args: json.RawMessage(`[]`), Backtrace: c.backtrace}); err != nil {
			t.Fatal(err)
		}

		if _, err := f.manager.Fetch(t.Context(), []string{"default"}, "w1"); err != nil {
			t.Fatal(err)
		}

		if err := f.manager.Fail(manager.FailReport{JID: jid, ErrType: "E", Message: "m", Backtrace: lines}); err != nil {
			t.Fatal(err)
		}

		var got oneJob

		f.call("GET", "/api/v1/jobs/"+jid, nil, &got)

		if len(got.Job.Failure.Backtrace) != c.want {
			t.Fatalf("backtrace %d: kept %d lines, want %d", c.backtrace, len(got.Job.Failure.Backtrace), c.want)
		}
	}
}

func TestSchedulesShowTheSourceOfEachCronEntry(t *testing.T) {
	store, err := storage.OpenBolt(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	jobs := manager.New(store)
	scheduler := cron.New(jobs, slog.New(slog.NewTextHandler(io.Discard, nil)))

	request := cron.ScheduleRequest{Tag: "shop", Entries: []cron.Entry{{Schedule: "0 0 * * *", Job: cron.JobTemplate{Type: "refill"}}}}

	if err := scheduler.Schedule(request); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(httpapi.Handler(jobs, httpapi.Options{Token: token, Scheduler: scheduler}))

	t.Cleanup(func() {
		server.Close()
		store.Close()
	})

	f := &fixture{t: t, manager: jobs, server: server}

	var schedules struct {
		Cron []map[string]any `json:"cron"`
	}

	f.call("GET", "/api/v1/schedules", nil, &schedules)

	if len(schedules.Cron) != 1 {
		t.Fatalf("unexpected cron: %+v", schedules.Cron)
	}

	entry := schedules.Cron[0]

	if entry["source"] != "client" || entry["tag"] != "shop" || entry["jobtype"] != "refill" || entry["queue"] != "default" || entry["next"] == nil {
		t.Fatalf("a client entry must show its source and tag: %+v", entry)
	}
}

// startScheduler serves the API with a scheduler that has one entry of the
// tag shop, and returns the fixture, the scheduler, and the entry id.
func startScheduler(t *testing.T) (*fixture, *cron.Scheduler, string) {
	t.Helper()

	store, err := storage.OpenBolt(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	jobs := manager.New(store)
	scheduler := cron.New(jobs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	retry := 3

	entry := cron.Entry{Schedule: "0 9 * * 1-5", Job: cron.JobTemplate{Type: "invoices.issue", Queue: "billing", Retry: &retry, Args: []any{7}}}

	if err := scheduler.Schedule(cron.ScheduleRequest{Tag: "shop", Entries: []cron.Entry{entry}}); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(httpapi.Handler(jobs, httpapi.Options{Token: token, Scheduler: scheduler}))

	t.Cleanup(func() {
		server.Close()
		store.Close()
	})

	return &fixture{t: t, manager: jobs, server: server}, scheduler, scheduler.Upcoming()[0].ID
}

type scheduleList struct {
	Cron        []map[string]any `json:"cron"`
	StalePauses []map[string]any `json:"stale_pauses"`
	Tags        []map[string]any `json:"tags"`
}

func TestScheduleEntriesHaveAnIDTheirJobAndTheirRuns(t *testing.T) {
	f, _, id := startScheduler(t)

	var created map[string]string

	if status := f.call("POST", "/api/v1/schedules/"+id+"/run", nil, &created); status != http.StatusCreated || !strings.HasPrefix(created["jid"], "cron-manual-"+id) {
		t.Fatalf("unexpected run now: %d %+v", status, created)
	}

	if _, err := f.manager.Fetch(f.t.Context(), []string{"billing"}, "w1"); err != nil {
		t.Fatal(err)
	}

	if err := f.manager.Fail(manager.FailReport{JID: created["jid"], ErrType: "Timeout", Message: "no answer"}); err != nil {
		t.Fatal(err)
	}

	var listed scheduleList

	f.call("GET", "/api/v1/schedules", nil, &listed)

	entry := listed.Cron[0]
	template := entry["job"].(map[string]any)
	last := entry["last"].(map[string]any)

	if entry["id"] != id || len(entry["next_runs"].([]any)) != 5 || entry["paused"] != nil {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	if template["queue"] != "billing" || template["retry"] != float64(3) || template["reserve_for"] != float64(1800) || len(template["args"].([]any)) != 1 {
		t.Fatalf("unexpected job template: %+v", template)
	}

	if last["jid"] != created["jid"] || last["status"] != "failed" || last["manual"] != true || last["error"] != "Timeout: no answer" || len(entry["history"].([]any)) != 1 {
		t.Fatalf("unexpected last run: %+v", entry)
	}

	if len(listed.Tags) != 1 || listed.Tags[0]["tag"] != "shop" || listed.Tags[0]["workers"] != float64(0) || listed.Tags[0]["last_seen"] != nil {
		t.Fatalf("unexpected tags: %+v", listed.Tags)
	}
}

func TestPauseAndResumeAScheduleEntry(t *testing.T) {
	f, scheduler, id := startScheduler(t)

	var pause map[string]any

	if status := f.call("POST", "/api/v1/schedules/"+id+"/pause", map[string]string{"by": "Ana"}, &pause); status != http.StatusOK || pause["paused_by"] != "Ana" || pause["paused_at"] == "" {
		t.Fatalf("unexpected pause: %d %+v", status, pause)
	}

	var listed scheduleList

	f.call("GET", "/api/v1/schedules", nil, &listed)

	if paused := listed.Cron[0]["paused"].(map[string]any); paused["paused_by"] != "Ana" {
		t.Fatalf("unexpected entry: %+v", listed.Cron[0])
	}

	changed := cron.Entry{Schedule: "0 10 * * 1-5", Job: cron.JobTemplate{Type: "invoices.issue", Queue: "billing"}}

	if err := scheduler.Schedule(cron.ScheduleRequest{Tag: "shop", Entries: []cron.Entry{changed}}); err != nil {
		t.Fatal(err)
	}

	f.call("GET", "/api/v1/schedules", nil, &listed)

	if len(listed.StalePauses) != 1 || listed.StalePauses[0]["id"] != id || listed.StalePauses[0]["schedule"] != "0 9 * * 1-5" {
		t.Fatalf("a pause of a changed entry must be stale: %+v", listed.StalePauses)
	}

	if status := f.call("POST", "/api/v1/schedules/"+id+"/resume", nil, nil); status != http.StatusOK {
		t.Fatalf("unexpected resume status %d", status)
	}

	f.call("GET", "/api/v1/schedules", nil, &listed)

	if len(listed.StalePauses) != 0 {
		t.Fatalf("a resume must clear a stale pause: %+v", listed.StalePauses)
	}
}

func TestScheduleActionsCheckTheEntry(t *testing.T) {
	f, _, _ := startScheduler(t)

	cases := []struct {
		method, path string
		status       int
	}{
		{"POST", "/api/v1/schedules/ffffffffffff/run", http.StatusNotFound},
		{"POST", "/api/v1/schedules/ffffffffffff/pause", http.StatusNotFound},
		{"POST", "/api/v1/schedules/nothex/run", http.StatusBadRequest},
		{"POST", "/api/v1/schedules/nothex/resume", http.StatusBadRequest},
		{"DELETE", "/api/v1/schedules/tags/bad%20tag", http.StatusBadRequest},
	}

	for _, current := range cases {
		if status := f.call(current.method, current.path, nil, nil); status != current.status {
			t.Fatalf("%s %s: got %d, want %d", current.method, current.path, status, current.status)
		}
	}

	plain := start(t)

	if status := plain.call("POST", "/api/v1/schedules/ffffffffffff/run", nil, nil); status != http.StatusNotFound {
		t.Fatalf("no scheduler must answer 404: %d", status)
	}
}

func TestRemoveTheEntriesOfATag(t *testing.T) {
	f, _, _ := startScheduler(t)

	for range 2 {
		if status := f.call("DELETE", "/api/v1/schedules/tags/shop", nil, nil); status != http.StatusOK {
			t.Fatalf("unexpected status %d", status)
		}
	}

	var listed scheduleList

	f.call("GET", "/api/v1/schedules", nil, &listed)

	if len(listed.Cron) != 0 || len(listed.Tags) != 0 {
		t.Fatalf("the entries of the tag must go: %+v", listed)
	}
}
