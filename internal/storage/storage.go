// Package storage persists jobs. Each exported operation is one atomic change.
package storage

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/thadeu/anway/internal/job"
)

var (
	ErrDuplicateJob = errors.New("job id already exists")
	ErrNotReserved  = errors.New("job is not reserved")
	ErrNotUnique    = errors.New("job not unique")
	ErrClosed       = errors.New("storage is closed")
)

// RejectedError is a client error. It does not roll back a commit group.
type RejectedError struct {
	Message string
}

func (e *RejectedError) Error() string {
	return e.Message
}

type BatchDefinition struct {
	ParentBID   string   `json:"parent_bid,omitempty"`
	Description string   `json:"description,omitempty"`
	Success     *job.Job `json:"success,omitempty"`
	Complete    *job.Job `json:"complete,omitempty"`
}

type BatchStatus struct {
	BID           string `json:"bid"`
	ParentBID     string `json:"parent_bid,omitempty"`
	Description   string `json:"description,omitempty"`
	CreatedAt     string `json:"created_at"`
	CompleteState string `json:"complete_st"`
	SuccessState  string `json:"success_st"`
	Total         int64  `json:"total"`
	Pending       int64  `json:"pending"`
	Failed        int64  `json:"failed"`
}

type Track struct {
	JID       string `json:"jid"`
	State     string `json:"state"`
	UpdatedAt string `json:"updated_at,omitempty"`
	Percent   *int   `json:"percent,omitempty"`
	Desc      string `json:"desc,omitempty"`
}

type TrackUpdate struct {
	JID          string `json:"jid"`
	Percent      *int   `json:"percent"`
	Desc         string `json:"desc"`
	ReserveUntil string `json:"reserve_until"`
}

type Outcome int

const (
	Retry Outcome = iota
	Dead
	Discard
)

// Disposition tells the store where a failed job goes.
type Disposition struct {
	Outcome Outcome
	At      time.Time
}

// Decide updates the failure data of a job and returns its next location.
type Decide func(j *job.Job) Disposition

type Stats struct {
	Queues    map[string]uint64 `json:"queues"`
	Scheduled uint64            `json:"scheduled"`
	Retries   uint64            `json:"retries"`
	Working   uint64            `json:"working"`
	Dead      uint64            `json:"dead"`
	Processed uint64            `json:"processed"`
	Failures  uint64            `json:"failures"`
	Expired   uint64            `json:"expired"`
	Paused    []string          `json:"paused"`
}

// Throttle limits how many jobs of a queue can run. Zero disables a limit.
type Throttle struct {
	Concurrency int
	Worker      int
	Timeout     time.Duration
}

// Mutation changes the jobs of one set that match the filter.
type Mutation struct {
	Command string
	Target  string
	Match   func(j *job.Job, encoded []byte) bool
	Filter  JobFilter
}

type Store interface {
	Push(j *job.Job, now time.Time) error
	PushBulk(jobs []*job.Job, now time.Time) (map[string]error, error)
	Fetch(queues []string, wid string, now time.Time) (*job.Job, error)
	Ack(jid string) (string, error)
	Fail(jid string, now time.Time, decide Decide) (string, error)
	MoveDue(now time.Time, limit int) (int, error)
	ExpireReservations(now time.Time, limit int, decide Decide) (int, error)
	SweepLocks(now time.Time, limit int) (int, error)
	SweepExpired(now time.Time, limit int) (int, error)
	BatchNew(definition BatchDefinition, now time.Time) (string, error)
	BatchOpen(bid string) error
	BatchCommit(bid string, now time.Time) error
	BatchStatus(bid string) (BatchStatus, error)
	TrackGet(jid string, now time.Time) (Track, error)
	TrackSet(update TrackUpdate, now time.Time) error
	Mutate(mutation Mutation, now time.Time) (int, error)
	PauseQueues(names []string) error
	ResumeQueues(names []string) error
	RemoveQueues(names []string) error

	// RemoveQueue deletes one queue and its waiting jobs in one batch. It
	// returns the count of deleted jobs, and false when the queue does not exist.
	RemoveQueue(name string) (int, bool, error)
	SetThrottles(throttles map[string]Throttle)
	Snapshot(path string) error
	Stats() (Stats, error)
	QueueDetails() ([]QueueInfo, error)
	ListJobs(set, cursor string, limit int, filter JobFilter) (JobPage, error)
	// Job finds one job in any set by its jid. Found is false when no job
	// has the jid: it finished, or it never existed.
	Job(jid string) (entry JobEntry, found bool, err error)
	JobGroups(set string, maxScan int) (JobGroups, error)
	BusyByWorker() (map[string]int, error)
	LeaseCounts(now time.Time) (map[string]int, error)
	Batches(limit int) ([]BatchSummary, error)
	ClearQueue(name string) (int, error)
	SaveMetrics(minutes []MetricMinute) error
	LoadMetrics(first, last int64) ([]MetricMinute, error)
	PruneMetrics(before int64, limit int) (int, error)
	SaveWorkerSetting(name string, setting WorkerSetting) error
	LoadWorkerSetting(name string) (WorkerSetting, bool, error)
	DeleteWorkerSetting(name string) error
	Subscribe(subscription Subscription, now time.Time) error
	Unsubscribe(topic, queue, jobtype string) error
	Subscriptions(topic string) ([]Subscription, error)
	Publish(event Event, now time.Time) (Published, error)
	PublishBulk(events []Event, now time.Time) ([]Published, []error, error)
	SaveSchedule(tag string, entries json.RawMessage, now time.Time) error
	DeleteSchedule(tag string) error
	Schedules() ([]ClientSchedule, error)
	CronRuns() (map[string][]CronRun, error)
	KeepCronRuns(ids []string) error
	SaveCronPause(pause CronPause) error
	DeleteCronPause(id string) error
	CronPauses() ([]CronPause, error)
	SaveTagSeen(tag string, at time.Time) error
	TagsSeen() (map[string]time.Time, error)
	Flush() error
	Close() error
}
