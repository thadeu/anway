# Changelog

## [Unreleased]

## [0.9.4] - 2026-12-16

### Changed

- Connection loss: every client has the same reconnect limit (`reconnect_timeout`, 30 s, waits up to 2 s apart), and a worker sends its `SUBSCRIBE` and `SCHEDULE` again after a reconnect, so a server that lost its data dir gets them back. See [clients.md](docs/dev/clients.md#connection-loss).

## [0.9.3] - 2026-12-16

### Added

- Connection loss, in the client contract: a client resends a command on a new connection after a connection error, opens again a pooled connection idle for more than 30 s, turns on TCP keepalive, and a worker waits for the server and survives its restart. A stale socket in a pool no longer fails a push. See [clients.md](docs/dev/clients.md#connection-loss).

## [0.9.2] - 2026-12-10

## [0.9.1] - 2026-12-09

### Added

- Async push, in the client contract: `push_async` hands the job to a pusher in the client and returns at once; the pusher sends `PUSHB` batches (100 jobs, or what it has after 5 ms), with back pressure (`max_pending`), retries, `on_error`, `flush` and `close`. See [clients.md](docs/dev/clients.md#async-push), [async-push.md](docs/dev/async-push.md) and scenarios A01 to A06.
- `GET /api/v1/overview` has `pushes`: the push latency of the last minute (p50, p99, max), the count of `PUSH` and `PUSHB`, and the job sizes.
- `test/load`: a web app that pushes one 100 KB job per request at 50 per second, with workers running, sync and async. On a laptop a request waits about 14 ms with `PUSH` and 30 µs with an async push; a burst of 1000 jobs goes in 10 `PUSHB`.

## [0.8.1] - 2026-12-09

## [0.8.0] - 2026-12-09

### Breaking

The server env vars have the `ANWAY_` prefix. 0.8.0 still reads the old names, with one warning at start for each. 0.9.1 removes them. See [configuration.md](docs/dev/configuration.md#old-names).

| Old | New |
|---|---|
| `BIND_ADDR` | `ANWAY_ADDR` |
| `DATA_DIR` | `ANWAY_DATA_DIR` |
| `CONF_DIR` | `ANWAY_CONF_DIR` |
| `SERVER_PASSWORD` | `ANWAY_PASSWORD` |
| `WEB_ADDR` | `ANWAY_API_ADDR` |
| `WEB_TOKEN` | `ANWAY_API_TOKEN` |
| `SHUTDOWN_TIMEOUT` | `ANWAY_SHUTDOWN_TIMEOUT` |
| `ALLOW_FLUSH` | `ANWAY_ALLOW_FLUSH` |
| `TLS_CERT_FILE` | `ANWAY_TLS_CERT_FILE` |
| `TLS_KEY_FILE` | `ANWAY_TLS_KEY_FILE` |

### Added

- `docs/dev/webui.md`: run the web console beside the server.
