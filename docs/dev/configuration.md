# Configuration

Since 0.8.0, the server env vars have the `ANWAY_` prefix. A scope that many apps share (Docker Compose, Voodu) can also give a generic name such as `DATA_DIR` to another app, and the prefix prevents this.

| Env var | Default | Purpose |
|---|---|---|
| `ANWAY_ADDR` | `127.0.0.1:7419` | Work protocol address |
| `ANWAY_DATA_DIR` | `./data` | Storage directory |
| `ANWAY_CONF_DIR` | `./conf.d` | YAML settings directory |
| `ANWAY_PASSWORD` | Empty | Client password. Required when `ANWAY_ADDR` is not a loopback address. |
| `ANWAY_ALLOW_FLUSH` | `false` | Set to `true` to enable `FLUSH`. |
| `ANWAY_TLS_CERT_FILE` | Empty | TLS certificate. Set it with `ANWAY_TLS_KEY_FILE`. |
| `ANWAY_TLS_KEY_FILE` | Empty | TLS private key. |
| `ANWAY_API_ADDR` | Empty | HTTP API address for the web UI. Empty turns it off. |
| `ANWAY_API_TOKEN` | Empty | HTTP API token. Required when `ANWAY_API_ADDR` is not a loopback address. |
| `METRICS_RETENTION` | `24h` | Time that saved metrics stay. From `1h` to `60d`. Accepts Go durations and days, such as `30d`. |
| `BACKUP_DIR` | `$ANWAY_DATA_DIR/backups` | Snapshot directory. |
| `ANWAY_SHUTDOWN_TIMEOUT` | `30s` | Most time for running jobs to report at shutdown. The server stops sooner when no job runs. |
| `LOG_LEVEL` | `info` | Log level |

The server does not start with a public address and no password.

### Old names

0.8.0 still reads the names of 0.7, and logs one warning for each at start, such as `BIND_ADDR is deprecated, use ANWAY_ADDR`. 0.9.0 removes them.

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

- When both names are set, the new name wins.
- One exception: the Docker image sets `ANWAY_ADDR`, `ANWAY_DATA_DIR` and `ANWAY_CONF_DIR`. An old name that you set wins over these image defaults, so a deploy that changes only the image keeps its settings.

Use TLS when clients connect over a shared network. A password does not encrypt job data. See [tls.md](tls.md).

## Backup

`kill -USR1 <pid>` writes a consistent snapshot to `BACKUP_DIR`. The log shows `backup finished` or `backup failed`. The file appears only when it is complete.

To restore, stop the server and replace `$ANWAY_DATA_DIR/jobs.db` with a snapshot.

- Keep backups on a different disk. The default directory is on the data disk.
- The server does not delete old snapshots.
- A snapshot holds a long read transaction, so the data file can grow while it runs.
- Jobs after the snapshot are not in it.

## Flags

Flags have priority over env vars. The password has no flag, because a process list shows flags.

| Flag | Env var |
|---|---|
| `--bind` | `ANWAY_ADDR` |
| `--data-dir` | `ANWAY_DATA_DIR` |
| `--conf-dir` | `ANWAY_CONF_DIR` |
| `--tls-cert` | `ANWAY_TLS_CERT_FILE` |
| `--tls-key` | `ANWAY_TLS_KEY_FILE` |
| `--web` | `ANWAY_API_ADDR` |
| `--version` | None |
| `--help` | None |

## YAML settings

The server merges all `*.yml` and `*.yaml` files in `ANWAY_CONF_DIR`, in name order. `SIGHUP` reloads them. If a file is invalid, the old settings stay active. At boot, an invalid file stops the server. An unknown field is an error, so a typing error does not pass.

```yaml
throttles:
  api: { concurrency: 4, timeout: 60 }
  bulk: { worker: 5, timeout: 60 }

cron:
  - schedule: "*/5 * * * *"
    job:
      type: Cleanup
      queue: ops
      retry: 3
      args: [1]
      custom:
        expires_in: 60
```

- **Cron:** Schedules use UTC. Times missed during downtime do not run. With more than one server, each one pushes the job.
- **Throttles:** `concurrency` is a limit for all workers, and `worker` is a limit for each worker. `timeout` has a default of 60 seconds. A full throttle makes `FETCH` skip to the next queue.

### Cron from the app

Since 0.6.0, an app can also declare its cron entries in its own code or config, without access to `ANWAY_CONF_DIR`. The client sends them with `SCHEDULE`, and the server saves them on disk. A worker of an official client sends its declared entries each time it starts. This is the model of topic subscriptions.

```text
SCHEDULE {"tag":"shop","entries":[{"schedule":"0 0 * * *","job":{"type":"credits.refill","queue":"default","retry":3}}]}
+OK
UNSCHEDULE {"tag":"shop"}
+OK
```

- An entry has the same keys and defaults as a `cron` entry of a YAML file: `schedule`, and `job` with `type`, `queue`, `args`, `retry`, `reserve_for`, and `custom`.
- The entries belong to a tag, the name of the app, such as `shop`. The tag is required, and follows the queue name rule.
- `SCHEDULE` replaces all entries of the tag. So an entry that the app removes from its code goes away at the next start. `"entries": []` removes the tag.
- A bad schedule, an entry with no `job.type`, an unknown key, or a job that a push refuses, such as a bad queue name, is an error. Then nothing changes.
- A tag has at most 256 entries.
- `UNSCHEDULE` removes all entries of the tag. A missing tag is not an error.
- The entries stay after a restart, and they do not need a connected worker.
- The scheduler runs the entries of the YAML files and the entries of all tags together. `SIGHUP` reloads only the YAML files. The entries of the tags stay.
- `FLUSH` removes the entries of all tags.
- All processes with one tag must declare the same entries, because the last `SCHEDULE` wins. Give a process with other entries its own tag.
- `GET /api/v1/schedules` shows the source of each entry: `conf.d`, or `client` with its tag.

### Pause, run now, and history

Since 0.7.0, each cron entry has an id, and the web UI can pause it, run it now, and show its last runs. See [http-api.md](http-api.md#schedules).

- **Id:** a short hash of the source, the tag, the job type, and the schedule. A new `SCHEDULE` with the same entry keeps the id. A change of the schedule or the job type makes a new entry.
- **Pause:** a paused entry does not run on its schedule. Its next times still pass, and missed times do not run after a resume. The server saves the pause on disk, apart from the entries, so a restart and a new `SCHEDULE` of the tag, as at a deploy, do not resume it. A pause whose entry is gone is stale. The API shows it, and a resume clears it. `SIGHUP` keeps all pauses.
- **Run now:** pushes one job of the entry at once, also of a paused entry. The jid starts with `cron-manual-`. The schedule does not change.
- **History:** the server keeps the last 8 runs of each entry on disk: jid, status, push, start and end times, duration, and the error of the last failure. A run changes in the same write as its job, at each push, fetch, `ACK`, `FAIL`, expired reservation, and web action. The jid of a run names its entry: `cron-<id>-<random>`. A job that is not a run costs one prefix check. When an entry goes away, its runs go at the next change of the entries.
- **Workers of a tag:** the API counts the connected workers of each tag, and gives the last time that a worker of the tag was connected. The server saves that time when the last connection of a worker closes, so it stays after a restart.
- `FLUSH` removes the pauses, the runs, and the saved times of the tags.
