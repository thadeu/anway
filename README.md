<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="brand/png/lockup-on-dark.png">
    <img src="brand/png/lockup-on-light.png" alt="Anway" width="320">
  </picture>
</p>

# Anway

A [Clowk](https://clowk.in) product, planned at `anway.clowk.in`. A language-agnostic background job server. It is one binary with embedded disk storage, and it does not need Redis.

Any language can push a job, and a worker in another language can run it. For example, a Rails app pushes `email.send`, and a Go worker runs it.

> Status: phase 1 core.

## Quick start: server and web console on one host

Two containers: `anway` (the server) and `anway-webui` (the console). The console reads the server HTTP API on port 7420, so both need the same token.

**Server (`ghcr.io/thadeu/anway`):**

| Env var | Value | Why |
|---|---|---|
| `ANWAY_PASSWORD` | a random secret | Required: the image listens on `0.0.0.0:7419`. Your apps use it in `ANWAY_URL`. |
| `ANWAY_API_ADDR` | `0.0.0.0:7420` | Turns on the HTTP API for the console. Off when empty. |
| `ANWAY_API_TOKEN` | a random secret | Required with a non-loopback `ANWAY_API_ADDR`. |

**Console (`ghcr.io/thadeu/anway-webui`):**

| Env var | Value | Why |
|---|---|---|
| `ANWAY_API_URL` | `http://anway:7420` | The server API, by the name of the server container. Not `127.0.0.1`: inside a container, that is the console itself. |
| `ANWAY_API_TOKEN` | the same token as the server | A different token gets `401`. |
| `ANWAY_UI_PORT` | `8080` (default) | Console port. Not `PORT`, so it does not collide with the port of another app. |

**Your apps and workers:** `ANWAY_URL=tcp://:<ANWAY_PASSWORD>@<host>:7419`.

`compose.yml`:

```yaml
services:
  anway:
    image: ghcr.io/thadeu/anway:0.8.0
    environment:
      ANWAY_PASSWORD: change-me
      ANWAY_API_ADDR: 0.0.0.0:7420
      ANWAY_API_TOKEN: change-me-too
    volumes:
      - anway-data:/data
    ports:
      - "7419:7419"
    stop_grace_period: 35s

  anway-webui:
    image: ghcr.io/thadeu/anway-webui:0.8.0
    environment:
      ANWAY_API_URL: http://anway:7420
      ANWAY_API_TOKEN: change-me-too
    ports:
      - "127.0.0.1:8080:8080"
    depends_on:
      - anway

volumes:
  anway-data:
```

Then `docker compose up -d`, and open http://127.0.0.1:8080.

- Port 7420 is not published: only the console reaches it, on the Compose network.
- The console has no login. Publish it on `127.0.0.1` (as above), or behind a VPN, a firewall, or a proxy with sign-in.
- Port 7419 is open to your apps. Keep it on a private network, or use TLS ([docs/dev/tls.md](docs/dev/tls.md)).

More: [docs/dev/webui.md](docs/dev/webui.md) (Docker without Compose, Voodu, common errors).

## Run from source

```bash
mise install
go build -o bin/server ./cmd/server
ANWAY_DATA_DIR=./data ./bin/server
```

## Docker

```bash
docker run -p 7419:7419 -e ANWAY_PASSWORD=change-me -v anway-data:/data ghcr.io/thadeu/anway:latest
```

See [docs/dev/docker.md](docs/dev/docker.md).

## Download

Each `v*` tag publishes binaries for Linux and macOS, on x86-64 and arm64, at [Releases](https://github.com/thadeu/anway/releases).

## Configuration

Configure the server with env vars. A flag, such as `--bind`, has priority over its env var. See [docs/dev/configuration.md](docs/dev/configuration.md).

| Env var | Default | Purpose |
|---|---|---|
| `ANWAY_ADDR` | `127.0.0.1:7419` | Work protocol address (clients and workers). The Docker image uses `0.0.0.0:7419`. |
| `ANWAY_PASSWORD` | Empty | Client password. Required when `ANWAY_ADDR` is not a loopback address. |
| `ANWAY_DATA_DIR` | `./data` | Storage directory. The Docker image uses `/data`. |
| `ANWAY_CONF_DIR` | `./conf.d` | YAML settings (cron, throttles). The Docker image uses `/etc/anway/conf.d`. |
| `ANWAY_API_ADDR` | Empty (off) | HTTP API for the web console, such as `0.0.0.0:7420`. |
| `ANWAY_API_TOKEN` | Empty | HTTP API token. Required when `ANWAY_API_ADDR` is not a loopback address. |
| `ANWAY_TLS_CERT_FILE` | Empty | TLS certificate. Set it with `ANWAY_TLS_KEY_FILE`. |
| `ANWAY_TLS_KEY_FILE` | Empty | TLS private key. |
| `ANWAY_SHUTDOWN_TIMEOUT` | `30s` | Most time for running jobs to report at shutdown. |
| `ANWAY_ALLOW_FLUSH` | `false` | `true` turns on `FLUSH`, which deletes all data. |
| `METRICS_RETENTION` | `24h` | Time that saved metrics stay, from `1h` to `60d`. |
| `BACKUP_DIR` | `$ANWAY_DATA_DIR/backups` | Snapshot directory (`kill -USR1`). |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error`. |

Clients and workers read `ANWAY_URL`, such as `tcp://:<ANWAY_PASSWORD>@localhost:7419`. The web console reads `ANWAY_API_URL` and `ANWAY_API_TOKEN`. See [docs/dev/webui.md](docs/dev/webui.md).

Before 0.8.0, the names had no `ANWAY_` prefix (`BIND_ADDR`, `SERVER_PASSWORD`, `WEB_ADDR`, `WEB_TOKEN`, ...). 0.8.0 still reads them, with a warning. 0.9.0 removes them. See [the old names](docs/dev/configuration.md#old-names).

## Features

- Queues with priority order, pause, and resume.
- Scheduled jobs, retries with backoff, and a dead set.
- `MUTATE` for retries, scheduled jobs, and the dead set.
- Cron from YAML files or from the app (`SCHEDULE`), with pause, run now, and the last runs of each entry in the HTTP API. Unique jobs, expiring jobs, and queue throttling.
- Batches with callbacks and child batches, and job tracking.
- A death hook that pushes a notice job when a job dies.
- An HTTP API and a web console ([anway-webui](https://github.com/thadeu/anway-webui)).

## Goals

- **Agnostic:** Producers and workers use a simple TCP protocol.
- **Low memory:** Job data stays on disk, and memory use has a configured limit.
- **Reliable:** A confirmed job survives a process crash.
- **Simple operation:** One binary and one data directory.
- **Client compatibility:** Version 1 follows the public Faktory work protocol, so existing clients can connect.

## Documentation

- [SPEC.md](SPEC.md): Product requirements and scope.
- [docs/dev/architecture.md](docs/dev/architecture.md): Components and data flow.
- [docs/dev/protocol.md](docs/dev/protocol.md): Wire protocol.
- [docs/dev/job-lifecycle.md](docs/dev/job-lifecycle.md): Job states and retries.
- [docs/dev/storage.md](docs/dev/storage.md): Storage design.
- [docs/dev/batches.md](docs/dev/batches.md): Batches and job tracking.
- [docs/dev/worker-threads.md](docs/dev/worker-threads.md): Worker threads and autoscale.
- [docs/dev/topics.md](docs/dev/topics.md): Topics: one event to many queues.
- [docs/dev/http-api.md](docs/dev/http-api.md): HTTP API for the web UI.
- [docs/dev/configuration.md](docs/dev/configuration.md): Configuration.
- [docs/dev/docker.md](docs/dev/docker.md): Docker image.
- [docs/dev/webui.md](docs/dev/webui.md): Web console beside the server.
- [docs/dev/tls.md](docs/dev/tls.md): TLS with Let's Encrypt or Caddy.
- [docs/dev/clients.md](docs/dev/clients.md): Client repositories and rules.
- [docs/dev/development.md](docs/dev/development.md): Development rules.

## License

The server is licensed under [AGPL-3.0](LICENSE). The clients use MIT.
