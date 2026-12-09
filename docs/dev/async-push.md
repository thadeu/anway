# Async push

`push_async` puts a job in a pusher inside the client and returns at once. A background pusher sends the jobs with `PUSHB`. The client contract and its defaults are in [clients.md](clients.md#async-push).

## When to use it

An app that answers a request and pushes one job in it waits for the server on each request:

1. The client sends `PUSH` with the job JSON.
2. The server checks the job and writes it. It answers `OK` only after a synced write.
3. The request goes on.

The server shares one sync among the writes that arrive together (the group commit of `internal/storage/bolt.go`), so many clients do not each pay a full fsync. The wait is still one round trip plus one commit, and it grows with the size of the job and the load of the machine.

A measured case: a web service on a 2 vCPU machine answers 50 calls per second, and each call pushes one job with a compressed XML document of about 100 KB. The push was the slowest step of the call (p50 53 ms, p90 92 ms). With the push off, the same machine answered all 50 calls per second at p50 30 ms. `test/load/push_test.go` reproduces this case.

## How it works

- `push_async` checks the job and puts it in a queue in memory. It returns the jid.
- The pusher sends a `PUSHB` when it has `batch` jobs, or `linger` after the first job, whichever comes first. One `PUSHB` is one write in the server.
- When `max_pending` jobs wait, `push_async` does a normal `PUSH`. A slow server then slows the app, as a sync push does, and the memory of the app stays small.
- A failed `PUSHB` is retried. Jobs that the server refuses, and jobs whose retries end, go to `on_error`.
- At exit, the client flushes the pusher, for at most `close` timeout.

## What you trade

The server has an async job only after the flush. If the process dies before it (`kill -9`, out of memory, a host crash), the jobs in the pusher are lost. A deploy that stops the process with `SIGTERM` flushes first. Use `push` for jobs that must never be lost.

## Keep the job small

A job is JSON that the client writes, the server reads and writes to disk, and a worker reads again. A job of 100 KB costs that work on every push. Put an id in the args and let the worker read the document, when the document is in a store that the worker can reach.

## Check it

The Overview of the console shows the push latency of the server (p50 and p99 of the last minute) and the average job size. `GET /api/v1/overview` has the same values in `pushes`.
