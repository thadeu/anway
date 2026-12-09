# Changelog

## [Unreleased]

## [0.8.1] - 2026-12-09

## [0.8.0] - 2026-12-09

### Breaking

The server env vars have the `ANWAY_` prefix. 0.8.0 still reads the old names, with one warning at start for each. 0.9.0 removes them. See [configuration.md](docs/dev/configuration.md#old-names).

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
