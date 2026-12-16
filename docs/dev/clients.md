# Clients

Each client is its own repository. The server repository holds these rules and the shared conformance scenarios.

All repositories are public at `github.com/thadeu`. The project is open source first.

| Repository | Content | Language floor | Package format |
|---|---|---|---|
| `anway` | Server | Go 1.27 | One binary |
| `anway-go` | Go client and worker | Go 1.26 | Module `github.com/thadeu/anway-go`, with no AGPL code |
| `anway-ruby` | Ruby client and worker, Rails integration | Ruby 3.4, Rails 8.1 | Gem `anway`, with an optional Railtie |
| `anway-js` | Client and worker for Node and Bun | Node 24, Bun 1.2 | Package `@anway/client` in a pnpm workspace, TypeScript first, ESM and CommonJS |

We support only modern language versions. There is no legacy runtime support.

## Versions

Since 0.5.1, the server and the official clients have the same version number. Each release of one repository is also a release of the others, with the same number, even when one of them has no change.

- A client and a server with the same version are tested together. The client CI and release workflows run against the server release of the same version.
- The platform gems of `anway-ruby` contain the server of the same version.
- A client also works with an older server, but a feature that needs a new command, such as `PUSHB`, needs a server that has it.
- Release the server first, because the client workflows download its binary.

## Contract

The first client, `anway-go`, sets the client contract. All other clients have the same operations, argument order, defaults, and error kinds, with names in the style of each language.

The Ruby `Anway::Worker` module is the one exception. It is a job API above the Ruby client, and the client contract does not include it. It uses the client for all server calls.

## Input contract

Since version 0.4.0, every client takes the same input names when an app declares or pushes a job. The client translates them to the fields of the protocol, so the server does not change. One table, the same in every language, is less to remember than the wire fields.

| Contract key | Wire field | Note |
|---|---|---|
| `event` | `jobtype` | The name of what the job handles. In Ruby, the default is the class name. In Go and JS, it is the first argument of `on`. |
| `queue` | `queue` | Default `default`. |
| `retry` | `retry` | Default 25 (server). `0` discards at the first failure. `-1` goes to Dead at once. |
| `reserve_for` | `reserve_for` | Seconds. |
| `backtrace` | `backtrace` | Lines. |
| `at` | `at` | A time to run later. For a push, not for a declaration. |
| `unique_for` | `custom.unique_for` | Seconds. |
| `unique_until` | `custom.unique_until` | `success` or `start`. |
| `expires_in` | `custom.expires_in` | Seconds. |
| `expires_at` | `custom.expires_at` | A time. |
| `track` | `custom.track` | `true` sends `1`. |
| `on_dead` | `custom.on_dead` | `{event, queue}`. Its `event` goes to `jobtype`. |
| `custom` | `custom` | The app's own keys only. The keys above win over a key with the same name here. |
| `topics` | One `SUBSCRIBE` for each topic | With `event` as the job type, and the `queue`, `retry`, and `reserve_for` of the declaration. For a declaration, not for a push. |
| `cron` | One entry of a `SCHEDULE` for each schedule | A cron string, or a list of them. The job of each entry has `event` as its type, and the `queue`, `retry`, and `reserve_for` of the declaration. For a declaration, not for a push. |

Names follow the style of each language: `reserve_for` in Ruby, `reserveFor` in JS, `ReserveFor` in Go. Durations are seconds in Ruby and JS, and `time.Duration` in Go.

**Several option sets merge in order.** A declaration can take more than one set: repeated `anway_options` calls in Ruby, or more than one options argument in Go and JS. The merge rules are the same everywhere:

- A single value, such as `queue` or `retry`: the last set that has it wins.
- `topics` and `cron`: the values of all sets add up, in order, with no duplicates.
- `custom`: the hashes merge, and a later key wins.

**The worker API:**

| Language | Declaration | Push |
|---|---|---|
| Ruby | `anway_options event:, queue:, topics:, ...` in an `Anway::Worker` class. It can be called more than once. A subclass inherits all options except `event` and `topics`. | `perform_async`, `perform_in`, `perform_at`, and `set(...)` with the same keys. `Anway::Job.new(event, args, **options)`. |
| Go | `worker.On(event, handler, options ...Options)` | `anway.NewJob(event, args, options ...Options)` |
| JS | `worker.on(event, handler, ...options)` | `new Job(event, args, options)` |

- A worker has one handler for each event. A second `on` for the same event is an error. Several flows for one topic use several events, each subscribed to the topic.
- `on` is only for events. Lifecycle hooks, if a client adds them, get their own names, such as `onError`.
- `client.subscribe` and `client.unsubscribe` take `topic`, `queue`, and `event`, with `retry` and `reserve_for` for `subscribe`.

## Layers

1. **Connection:** Socket, TLS, handshake, RESP, reconnect, and pool.
2. **Client:** Push, bulk push, fetch, ack, fail, batch, track, queue, mutate, info, and the topic commands, with bulk publish, and the schedule commands.
3. **Worker:** Concurrency, heartbeat, quiet, terminate, job registry, and middleware.
4. **Framework integration:** Rails only, for now.

## Rules

- Clients generate `jid` and `wid`.
- All clients read the server address from `ANWAY_URL`. A client runs inside an app, so this name has the product prefix to prevent a collision with an app variable.
- URLs use `tcp://` or `tcp+tls://`.
- A client passes the scenarios in `conformance/scenarios.md` before a release.
- The `anway-js` client passes on Node and on Bun.

## Connection loss

A connection to the server never stays broken. Anway replaces brokers such as RabbitMQ, Kafka and Sidekiq, so a client heals its connections by itself. It does not wait for an app restart, on any server, free or paid.

A proxy, a NAT or a firewall on the path can close an idle TCP connection with no notice to the client. The server has no idle timeout, so a stale socket in a pool is the usual cause.

Every client does these things:

- **Resend on connection loss.** When a command fails with a connection error (EOF, reset, broken pipe, TLS error, timeout, failed handshake), the client closes that connection, opens a new one, sends `HELLO` again with the same identity, and sends the command again. The first resends go at once, then the client waits with exponential backoff and jitter, until its reconnect limit.
- **No resend on a server reply.** `-ERR` and `NOTUNIQUE` are answers, not connection errors.
- **Same jid after a resend.** A push carries a jid from the client, so a resend is safe. When the server says that the jid already exists after a resend, the first send got in, and the push counts as done. A `NOTUNIQUE` after a resend stays an error: the client can not tell its own lock from the lock of another job.
- **Idle check.** A pooled connection unused for more than 30 seconds (configurable) is closed and opened again before use.
- **TCP keepalive** on every socket, with a first probe after 15 seconds idle where the platform allows it.
- **Workers never stop on a connection loss.** A worker that starts before the server waits for it, and the fetch and beat loops continue after a server restart, with a backoff up to 30 seconds. A wrong password or a bad cron entry still stops the start.
- **Workers declare again after a reconnect.** When a call succeeds on a new connection after a connection loss, the worker sends all its `SUBSCRIBE` commands and its `SCHEDULE` again, before its next `FETCH` or after its next beat. Both are idempotent, and a server that lost its data dir gets them back.

| Option | Go | Ruby | JS | Default |
|---|---|---|---|---|
| Idle limit | `IdleTimeout` | `idle_timeout` | `idleTimeout` | 30 s |
| Reconnect limit | `ReconnectTimeout` | `reconnect_timeout` | `reconnectTimeout` | 30 s. Resends go at once 3 times, then 100 ms doubling up to 2 s, with jitter. A negative value (Ruby: `nil`) turns the retry off. |
| Keepalive | `KeepAlive` | always on | `keepAlive` | 15 s |

## Worker shutdown

- `quiet` stops fetching. The worker stays alive and continues to beat.
- `terminate` or a local stop request gives running jobs a shutdown timeout, then cancels them, then gives a short grace time.
- After the grace time, the worker fails jobs that still run and stops. A late result is ignored.
- A worker does not cancel a fetch in progress, because the reply can hold a job.
- After an empty reply that returns at once, the worker waits a short time, because a quiet server replies with no delay.

## Topics

- Topics are part of the protocol. Every client library implements `publish`, `subscribe`, and `unsubscribe`, and lets a worker declare its subscriptions with the `topics` key of the [input contract](#input-contract), and send them with `SUBSCRIBE` when it starts. See [topics.md](topics.md#client-requirements).
- It passes scenarios T01 to T06.

## Schedules

- Every client implements `schedule(tag, entries)`, which sends `SCHEDULE`, and `unschedule(tag)`, which sends `UNSCHEDULE`. An entry has a `schedule` and a `job`, with the keys of a cron entry in a YAML file. See [configuration.md](configuration.md#cron-from-the-app).
- A worker declares cron entries with the `cron` key of the [input contract](#input-contract). When it starts, before its first `FETCH`, it sends all its entries in one `SCHEDULE` with its tag. A client can add other places to declare entries, such as a config file, and the worker sends all of them in the same `SCHEDULE`.
- A worker with entries and no tag does not start, and gives a clear error. A default tag can join the entries of two apps on one server, so the client does not make one.
- A worker with no entries sends no `SCHEDULE`, so it does not remove the entries that another process sent for its tag. To remove the last entry of a tag, call `unschedule(tag)`.
- It passes scenarios S01 to S03.

## Async push

A request that pushes a job waits for the `OK` of the server, which comes after a synced write. In an app that answers many requests per second and pushes one job in each, that wait is part of every answer. An async push takes the job, returns at once, and a background pusher sends the jobs with `PUSHB`. See [async-push.md](async-push.md).

Every client implements it with these names and defaults:

| Name | Default | Meaning |
|---|---|---|
| `push_async(job)` (`pushAsync`, `PushAsync`) | | Puts the job in the pusher and returns its jid. It does not wait for the server. |
| `batch` | 100 | The pusher sends a `PUSHB` when it has this many jobs. At most 1000, the `PUSHB` limit. |
| `linger` | 5 ms | The pusher also sends the jobs it has after this time, so a lone job does not wait for a full batch. |
| `max_pending` | 10000 | When this many jobs wait, `push_async` does a normal `PUSH` and waits for it (back pressure). No job is dropped and memory does not grow. |
| `retries` | 3 | A `PUSHB` that fails (connection error, timeout) is sent again after 100 ms, 200 ms and 400 ms. |
| `on_error` | log | Called with the jobs and the reason when the retries end, and for each job that the `PUSHB` answer refuses (a duplicate jid, a unique lock). The default writes the job JSON to the log, so a human can push it again. |
| `flush(timeout)` | | Sends the waiting jobs now and returns when the server has them, or when the timeout ends. |
| `close(timeout)` | 5 s | Flushes, then stops the pusher. A process exit calls it. |

Rules:

- One pusher per client, started at the first `push_async`. A forked process starts its own and never sends the jobs of the parent.
- The pusher takes a connection from the pool only while it sends one `PUSHB`, so it holds at most one connection that a request could need.
- The jobs of one `PUSHB` keep the order of their `push_async` calls.
- `push_async` checks the job (type, queue, args are JSON) before it returns, as `push` does, so a bad job raises in the caller.
- A client in a test mode that runs jobs at once (Ruby `Anway::Testing`) treats `push_async` as `push`.
- An async push answers before the server has the job. A process that dies before the flush (`kill -9`, out of memory) loses the jobs in its pusher. Use it for jobs that an app can lose in a crash, such as events and notifications. Use `push` for money and other state that must not be lost.
- It passes scenarios A01 to A06.

## Worker threads

- A worker sends its thread count in HELLO and in each `BEAT` as `concurrency`, and its queues, tag, and name in HELLO. See [worker-threads.md](worker-threads.md#client-requirements).
- When a `BEAT` reply has `concurrency`, the worker starts or stops threads. A thread that stops first finishes its job.
- A worker with a limit, such as the size of its database pool, sends it in HELLO as `max_concurrency`.
- The config can start the worker with autoscale on: `autoscale: {max}` in HELLO.

## anway-js build

Write the source in TypeScript. Use tsup, which uses esbuild, for ESM, CommonJS, and type declarations. Use pnpm and the standard ESLint rules. The public API is `Anway.Client`, `Anway.Worker`, and `Anway.Job`, from the default export.

## Rails

- The native API is a module with `perform` and `perform_async`.
- An optional ActiveJob adapter supports existing jobs.
- The server owns retries. The adapter sends `retry: -1` for jobs that use `retry_on`, so that one failure does not retry twice and the final error goes to the dead set.
- Pushes from a request use a connection pool and a timeout.

## Order

1. Conformance scenarios in this repository.
2. `anway-go`.
3. `anway-ruby`, without Rails.
4. Rails integration in `anway-ruby`.
5. `anway-js`.

Later clients: Rust, Java, Kotlin, and Swift.
