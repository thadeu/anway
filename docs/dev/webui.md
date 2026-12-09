# Web console

The console (`anway-webui`, image `ghcr.io/thadeu/anway-webui`) shows queues, jobs, cron entries and metrics. It reads the server through the HTTP API.

## The two ports

| Port | Env var | Used by |
|---|---|---|
| 7419 | `ANWAY_ADDR` | Clients and workers (work protocol). Password: `ANWAY_PASSWORD`. |
| 7420 | `ANWAY_API_ADDR` | The console (HTTP API). Token: `ANWAY_API_TOKEN`. |

The API is off by default. The console needs it. See [http-api.md](http-api.md).

## Console env vars

| Env var | Default | Purpose |
|---|---|---|
| `ANWAY_API_URL` | `http://127.0.0.1:7420` | The API URL, as the console sees it |
| `ANWAY_API_TOKEN` | Empty | The same token as the server |
| `ANWAY_UI_PORT` | `8080` | Console port |
| `ANWAY_UI_HOST` | `0.0.0.0` | Console address |

Since 0.8.1. Before, the console read `PORT` and `HOST`. They still work until 0.9.0, with a warning, but a shared scope can give them to another app, such as Rails.

## Docker

```sh
docker network create anway

docker run -d --name anway --network anway \
  -e ANWAY_PASSWORD=change-me \
  -e ANWAY_API_ADDR=0.0.0.0:7420 \
  -e ANWAY_API_TOKEN=change-me-too \
  -v anway-data:/data \
  -p 7419:7419 \
  ghcr.io/thadeu/anway:0.8.0

docker run -d --name anway-webui --network anway \
  -e ANWAY_API_URL=http://anway:7420 \
  -e ANWAY_API_TOKEN=change-me-too \
  -p 127.0.0.1:8080:8080 \
  ghcr.io/thadeu/anway-webui:0.8.0
```

Port 7420 is not published: only the console reaches it.

## Docker Compose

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

  anway-webui:
    image: ghcr.io/thadeu/anway-webui:0.8.0
    environment:
      ANWAY_API_URL: http://anway:7420
      ANWAY_API_TOKEN: change-me-too
    ports:
      - "127.0.0.1:8080:8080"

volumes:
  anway-data:
```

## Voodu

Put the server (a statefulset) and the console (a deployment) in one scope. Set the token once for the scope, so both read the same value:

```sh
vd config <scope> set ANWAY_PASSWORD=change-me ANWAY_API_TOKEN=change-me-too
```

- Server: `ANWAY_API_ADDR=0.0.0.0:7420`.
- Console: `ANWAY_API_URL=http://anway-0.<scope>.voodu:7420`, and `ANWAY_UI_PORT` for the console port.

## Common errors

- **"The anway server did not answer"**: the API is off (`ANWAY_API_ADDR` is empty), `ANWAY_API_URL` is wrong, or the server listens on `127.0.0.1` inside its container. In a container, use `0.0.0.0:7420`.
- **A token that does not match**: the API answers `401`. Set the same `ANWAY_API_TOKEN` on the server and the console.

## Security

The console has no login. Anyone who reaches it can change and delete jobs. Publish it only on loopback, or behind a firewall, a VPN, or a host app that signs in its users.
