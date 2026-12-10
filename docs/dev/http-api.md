# HTTP API

The web UI uses this API. Job traffic never uses it: producers and workers use the TCP protocol, and the API can be off without effect on jobs.

The API is off by default. Set `ANWAY_API_ADDR`, for example `127.0.0.1:7420`. A non-loopback address needs `ANWAY_API_TOKEN`.

## Authentication

Routes under `/api` need `Authorization: Bearer <ANWAY_API_TOKEN>` when a token is set. `GET /healthz` needs no token.

Do not give the token to a browser. A proxy, such as the web UI image or the Rails mount, holds it.

## Routes

| Method | Path | Result |
|---|---|---|
| GET | `/healthz` | `{"status":"ok"}` |
| GET | `/api/v1/overview` | Server, job states, totals, threads (`busy`, `total`, and `max`: the autoscale max of each worker, or its count when autoscale is off), live rate per second, workers, queues, paused queues, and `pushes`: the PUSH and PUSHB of the last minute (since 0.9.1, see below) |
| GET | `/api/v1/metrics?range=` or `?from=&until=` | Done and failed jobs, and the peak of worker threads. See Metrics. |
| GET | `/api/v1/queues` | Size, paused, oldest job age, jobs per minute, time to clear |
| POST | `/api/v1/queues/{name}/pause` | Pause |
| POST | `/api/v1/queues/{name}/resume` | Resume |
| DELETE | `/api/v1/queues/{name}/jobs` | Delete the waiting jobs. The paused state stays. |
| DELETE | `/api/v1/queues/{name}?force=` | Remove the queue and its waiting jobs (since 0.8.0). See [Remove a queue](#remove-a-queue). |
| GET | `/api/v1/jobs?set=&limit=&cursor=&queue=&jobtype=&worker=` | One page of jobs |
| GET | `/api/v1/jobs/groups?set=` | Jobs grouped by cause |
| GET | `/api/v1/jobs/{jid}` | One job in any set, with its `set`, or 404. See [One job](#one-job). |
| POST | `/api/v1/jobs/actions` | Requeue, kill, or discard jobs |
| POST | `/api/v1/jobs` | Enqueue a job. The body is a job payload. |
| GET | `/api/v1/workers` | Worker processes: hostname, pid, tag, name, queues, threads, busy count, start time, last beat |
| PATCH | `/api/v1/workers/{wid}` | Change the threads of a worker, or its autoscale. See [Workers](#workers). |
| GET | `/api/v1/topics` | Topics, their subscriptions, and the connected workers that fetch from each subscription queue. See [topics.md](topics.md#http-api-and-web-ui). |
| GET | `/api/v1/schedules` | Cron entries with their next runs, job, pause and last runs, the workers of each tag, and throttles in use. See [Schedules](#schedules). |
| POST | `/api/v1/schedules/{id}/run` | Push one job of a cron entry now. The schedule does not change. |
| POST | `/api/v1/schedules/{id}/pause` | Pause a cron entry. Optional body `{"by": "name"}`. |
| POST | `/api/v1/schedules/{id}/resume` | Remove the pause of a cron entry |
| DELETE | `/api/v1/schedules/tags/{tag}` | Remove all cron entries of a tag, as `UNSCHEDULE` does |
| GET | `/api/v1/batches` | Batches, up to 200 |

Errors are `{"error":"..."}` with status 400, 401, 409, or 500. A unique lock conflict is 409.

## Jobs

`set` is `retries`, `scheduled`, `dead`, `working`, `waiting`, or `queue:<name>`. `working` holds the running jobs. `waiting` holds the waiting jobs of all queues, oldest first by enqueue time. `queue:<name>` holds the waiting jobs of one queue, in queue order. `limit` is 1 to 200, and the default is 50. `next_cursor` is blank on the last page. Each page is one short read transaction.

Filters are optional, and an empty filter matches all jobs:

| Filter | Matches |
|---|---|
| `queue` | The queue name, exactly |
| `jobtype` | A part of the job type, or of `custom.wrapped`, the class that a wrapper job such as an Active Job job runs |
| `worker` | The worker id that runs the job, exactly |

With a filter, one page reads at most 5,000 jobs. So a page can have fewer jobs than `limit`, or none, and still have a `next_cursor`. Read pages until `next_cursor` is blank.

Each job has `group`, the same value that `/jobs/groups` returns. A waiting job has `enqueued_at`. A running job has `worker` and `started_at`, and `at` is the end of its reservation.


## Remove a queue

`DELETE /api/v1/queues/{name}` does the same as `QUEUE REMOVE` on the job port, for one queue. It deletes the queue and its waiting jobs in one batch.

- `200 {"removed": "<name>", "deleted": <waiting jobs>}`.
- `404` when the queue does not exist, and `400` for an invalid name.
- `409 {"error": "...", "workers": ["<wid>", ...]}` when a connected worker reads the queue. The worker would make the queue again on its next fetch, so the remove would not hold. `?force=true` skips this check.

A job that a worker runs now, and a scheduled or retry job of the queue, do not change. When such a job goes back to the queue, the queue is made again.

## One job

`GET /api/v1/jobs/{jid}` finds a job in any set by its jid, in one read: `{"set": "retries", "job": {...}}`. `set` is `waiting`, `working`, `retries`, `scheduled`, or `dead`. The job has the same fields as in a page of jobs, with `failure` (`retry_count`, `failed_at`, `next_at`, `errtype`, `message`, `backtrace`) when it failed.

A finished job is not kept, so its jid answers `404 {"error":"not found"}`, the same as a jid that never existed.

A failure keeps the first 30 lines of the backtrace that the worker sends. A job sets another number with `backtrace`, and `-1` keeps none.

## Groups

A group is the job type plus the error type and message, with numbers and long hex ids removed. So `timeout after 30s` and `timeout after 31s` are one group. The scan stops at 10,000 jobs and then returns `"truncated": true`.

## Actions

```json
{"action": "requeue", "set": "retries", "group": "9f2ca17e04d1"}
{"action": "kill", "set": "retries", "jids": ["a", "b"]}
{"action": "discard", "set": "dead", "all": true}
{"action": "kill", "set": "working", "all": true, "queue": "media"}
```

`action` is `requeue`, `kill`, or `discard`. `set` is `retries`, `scheduled`, `dead`, or `working`. A request needs `jids`, `group`, or `all`, so that an empty body never changes every job. The optional filters `queue`, `jobtype`, and `worker` limit the change, the same as in the job list. The result is `{"changed": n}`.

### Kill a running job

`working` accepts only `kill`. The job goes to the dead set with the failure `Killed: Killed while it ran`, and its throttle lease is released. In a batch, it counts as failed.

The server does not stop the worker process. The worker can still run the code to its end, but its `ACK` or `FAIL` for the job then fails with `job is not reserved`. Use kill to free a stuck reservation, or to stop a job that must not be retried. The protocol `MUTATE` command does not accept `working`.

## Workers

Each worker has `concurrency` (the threads it runs), `wanted` (the count that it gets at its next beat, or null), `scalable` (true when it can change its threads), `max_concurrency` (its limit, or null), and `autoscale` (`{"min","max"}`, or null).

`PATCH /api/v1/workers/{wid}` takes `concurrency`, `autoscale`, or both:

```json
{"concurrency": 12}
{"autoscale": {"max": 40}}
{"autoscale": {"min": 4, "max": 40}}
{"autoscale": false}
{"reset": true}
```

The reply is the worker. The worker gets the change at its next beat, up to 15 seconds later. The server saves the change for the worker name (hostname and tag), so a new process with that name starts with it, also after a restart. `{"reset": true}`, alone in the body, drops the saved setting and brings back the config of the worker. Each worker has `saved`: true when it runs on a saved setting. A missing `min` is the count that the worker started with. With autoscale on, `concurrency` must be between `min` and `max`.

| Status | When |
|---|---|
| 400 | A count outside 1 to 1000 or above `max_concurrency`, `min` above `max`, a body with no field, or `reset` with another field |
| 404 | No worker with this `wid` |
| 409 | The worker does not report its threads, for example a Faktory client |

[worker-threads.md](worker-threads.md) has the autoscale rule and an example.

## Metrics

| Range | Points | Source |
|---|---|---|
| `60s` | 60, one per second | Memory only |
| `15m`, `1h` | One per minute | Memory |
| `24h` | One per 10 minutes | Memory |
| `7d`, `30d`, `60d` | One per hour, 4 hours, and 8 hours | Saved minutes |

`?from=2026-11-03T14:10:00Z&until=2026-11-03T14:25:00Z` returns a custom window, such as a slice that a user drags on a chart. Both ends are RFC 3339 times, and the window is at most 60 days. The step is the smallest of 1, 5, 10, 15, 30, 60, 120, 240, 480, 720, or 1,440 minutes that gives at most 120 points. Minutes of the last 24 hours come from memory, and older minutes from the saved minutes. The reply has `"range": "custom"`, `from`, and `until`.

Each point has `time`, `done`, `failed`, and `threads`. `done` and `failed` add up over the step. `threads` is the peak of the total threads of the connected workers in the step: the server reads it each second and keeps the highest value of each minute. A chart can then show when autoscale raised the threads. The `60s` range has no thread peak, and minutes saved before this field existed read as 0.

The last point is the current minute or second, and it grows while the period runs. `overview.rate` is the average per second of the last 5 complete seconds.

`overview.pushes` (since 0.9.1) is the push latency of the last minute, from the read of a `PUSH` or `PUSHB` to its synced write:

```json
{"commands": 3000, "jobs": 3000, "bulk": 12, "p50_ms": 12.2, "p99_ms": 25.4, "max_ms": 40.1, "avg_bytes": 102400, "max_bytes": 150211, "window_seconds": 60}
```

- `commands` counts `PUSH` and `PUSHB`, and `bulk` the `PUSHB` among them. `jobs` counts the jobs of both.
- `avg_bytes` and `max_bytes` are the sizes of the command payloads. A big job costs time on each push: see [async-push.md](async-push.md#keep-the-job-small).
- The server keeps the last 2048 commands, so at more than about 34 commands per second the values cover less than a minute.
- A server before 0.9.1 has no `pushes`.

The server saves each changed minute once a minute and at shutdown, and loads the last 24 hours at boot. After SIGKILL, only the current minute is lost. Seconds are not saved. `METRICS_RETENTION` sets how long saved minutes stay, from 1 hour to 60 days.

## Schedules

`GET /api/v1/schedules` returns `cron`, `stale_pauses`, `tags`, and `throttles`. One entry of `cron`:

```json
{
  "id": "3f9a2c41d0be",
  "schedule": "0 9 * * 1-5",
  "jobtype": "invoices.issue",
  "queue": "billing",
  "next": "2026-11-18T09:00:00Z",
  "next_runs": ["2026-11-18T09:00:00Z", "2026-11-19T09:00:00Z", "2026-11-20T09:00:00Z", "2026-11-21T09:00:00Z", "2026-11-24T09:00:00Z"],
  "source": "client",
  "tag": "shop",
  "job": {"type": "invoices.issue", "queue": "billing", "retry": 5, "args": [], "reserve_for": 1800, "custom": null},
  "paused": {"paused_at": "2026-11-12T14:03:10.120Z", "paused_by": "Ana"},
  "last": {"jid": "cron-3f9a2c41d0be-9b1e04c2d7a3f650", "status": "failed", "pushed_at": "2026-11-17T09:00:00.004Z", "started_at": "2026-11-17T09:00:00.210Z", "finished_at": "2026-11-17T09:00:30.214Z", "duration_ms": 30004, "error": "SefazTimeout: no answer in 30 s"},
  "history": [{"jid": "cron-3f9a2c41d0be-9b1e04c2d7a3f650", "status": "failed", "...": "..."}]
}
```

- `id` is a short hash of the source, the tag, the job type, and the schedule. It stays the same across restarts, and across a new `SCHEDULE` with the same entry. A change of the schedule or the job type gives a new id.
- `source` is `conf.d` for an entry of a YAML file in `ANWAY_CONF_DIR`, or `client` for an entry that an app sent with `SCHEDULE`. A `client` entry also has its `tag`. The `conf.d` entries come first, in file order, then the `client` entries, by tag. See [configuration.md](configuration.md#cron-from-the-app).
- `next_runs` has the next 5 times, in UTC. `next` is the first of them.
- `job` is the job that the entry pushes, with the defaults of a push: `queue` `default`, `retry` 25, and `reserve_for` 1800.
- `paused` is null for an entry that runs on its schedule.
- `history` has the last 8 runs, newest first, and `last` is the first of them, or null. A run has `jid`, `status`, `pushed_at`, and when they apply `manual`, `started_at`, `finished_at`, `duration_ms`, and `error`. `status` is `pushed` (in a queue), `running`, `done`, `failed` (a retry comes, or `retry` is 0), or `dead`. `error` is the error of the last failure. See [configuration.md](configuration.md#pause-run-now-and-history).

`stale_pauses` lists the pauses whose entry is gone, for example because a deploy changed the schedule. Each one has `id`, `source`, `tag`, `jobtype`, `schedule`, `paused_at`, and `paused_by`. `POST /api/v1/schedules/{id}/resume` clears it.

`tags` has one item for each tag that has entries, in tag order: `{"tag": "shop", "workers": 1, "last_seen": "2026-11-17T12:04:55Z"}`. `workers` counts the worker processes of the tag that are connected now. `last_seen` is the last time that a worker of the tag was connected, or null when no worker was seen. A tag with entries and no worker is often an app that is gone.

### Actions

| Route | Reply |
|---|---|
| `POST /api/v1/schedules/{id}/run` | `201 {"id": "...", "jid": "cron-manual-..."}` |
| `POST /api/v1/schedules/{id}/pause` | `200` with the pause: `id`, `source`, `tag`, `jobtype`, `schedule`, `paused_at`, `paused_by` |
| `POST /api/v1/schedules/{id}/resume` | `200 {"id": "..."}`, also when the entry was not paused |
| `DELETE /api/v1/schedules/tags/{tag}` | `200 {"tag": "..."}`, also for a tag with no entries |

- An id that is not 12 hex digits, or a tag that does not follow the queue name rule, is `400`. An id that no entry has is `404` for `run` and `pause`. A server with no scheduler answers `404`.
- `pause` takes an optional body `{"by": "Ana"}`, the user who paused, up to 100 bytes. A pause of a paused entry keeps the first pause.
- `resume` also clears a stale pause.
- `DELETE /api/v1/schedules/tags/{tag}` is the same as `UNSCHEDULE`. A worker of the tag that starts sends its entries again.

## Limits

- Jobs per minute for a queue is the average of the last 5 complete minutes.
- Threads come from the optional `concurrency` field in `HELLO`. A client that does not send it counts as 0.
