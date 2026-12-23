<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg">
  <img alt="tapline" src="docs/logo.svg" width="320">
</picture>

**Hold the connections webhooks can't. Deliver the events as signed batches.**

[![CI](https://github.com/enyonee/tapline/actions/workflows/ci.yml/badge.svg)](https://github.com/enyonee/tapline/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/enyonee/tapline.svg)](https://pkg.go.dev/github.com/enyonee/tapline)
[![Go Report Card](https://goreportcard.com/badge/github.com/enyonee/tapline)](https://goreportcard.com/report/github.com/enyonee/tapline)
[![Go version](https://img.shields.io/github/go-mod/go-version/enyonee/tapline)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

</div>

tapline is a small Go service that holds long-lived connections to sources that
cannot call a webhook, and delivers their events to your HTTP API (the
*receiver*) in signed batches.

## Why

Slack Socket Mode, Discord Gateway, SSE streams, IMAP mailboxes and MQTT brokers
all need a process that stays connected, resumes after a drop and acknowledges
messages at the right moment. tapline is that process, so your backend stays a
plain stateless HTTP service: it receives batches, stores them, and answers 2xx.
The source is acknowledged only after that answer, and tapline itself stores no
events.

```mermaid
flowchart LR
    S["Sources<br/>WebSocket, SSE, poll,<br/>IMAP IDLE, MQTT"] --> T["tapline"]
    T -->|"signed batches<br/>(HMAC-SHA256)"| R["Your receiver<br/>(HTTP API)"]
    R -->|"2xx"| T
    T -->|"ack after 2xx"| S
```

## Protocols

| Transport   | What it covers                                                                                                |
| ----------- | ------------------------------------------------------------------------------------------------------------- |
| `websocket` | Stateful sessions driven by CEL rules: bootstrap request, heartbeat timers, resume, ack (Slack Socket Mode, Discord Gateway, Bluesky Jetstream, ...) |
| `sse`       | Server-sent events with `Last-Event-ID` resume and an idle watchdog                                           |
| `http_poll` | JSON polling (with long polling and a cursor in state) and RSS/Atom feeds                                     |
| `imap`      | IMAP IDLE (RFC 2177) with a fallback search, envelope, body preview and attachments                           |
| `mqtt`      | MQTT subscriptions with QoS 1 acknowledged only after delivery                                                 |

A connection is described by a JSON document (see [`examples/`](examples)).
Expressions inside it are [CEL](https://cel.dev); string templates use
`${...}`. Expressions see `msg` (the current message), `state` (persisted
values), `secret` (the connection's secrets by name), `resp` (the bootstrap or
poll answer), `items` (polled items) and `now`.

## How delivery works

- tapline learns what to hold from the receiver: it long-polls the desired
  state and holds exactly the listed connections at their revisions. Secrets
  are fetched from the receiver per connection and never written to disk.
- An event is acknowledged to the source (Slack ack, MQTT QoS 1 ack, poll
  cursor, `Last-Event-ID`, IMAP UID) **only after the receiver answered 2xx**.
  The batch and the cursor that follows it travel in one request, so the
  receiver can store both atomically.
- Websocket and SSE connections keep reading while a delivery is in flight;
  what accumulates is sent as the next batch (up to 100 events, 1 MiB). A
  request in flight when a connection stops is awaited (up to 10 s), not
  cancelled, so it is never sent twice with an unknown outcome. Retries after a
  network error or 5xx are expected: the receiver deduplicates by event id.
- Events are [CloudEvents 1.0](https://cloudevents.io) JSON. IMAP attachments
  are carried base64 in `files` (up to 32 files; a file over 512 KiB or past
  640 KiB per message is listed by name and size with `omitted`).
- `409 {"code": "stale_rev"}` closes the connection without reconnecting. Fatal
  errors (`auth_rejected`, `url_not_public`, ...) put the connection into
  `error` until a new revision; everything else backs off from 1 s to 5 min,
  honouring `Retry-After`.
- tapline stores no events itself: durability lives in the receiver.

## Quick start

You need an HTTP receiver that implements the [receiver protocol](#receiver-protocol).

```bash
export TAPLINE_API_URL=https://receiver.example.com/tapline
export TAPLINE_SECRET=$(openssl rand -hex 32)   # at least 32 bytes, shared with the receiver
```

Run from source:

```bash
go run ./cmd/tapline
```

Install the binary:

```bash
go install github.com/enyonee/tapline/cmd/tapline@latest
tapline
```

Docker (build locally; no image is published):

```bash
docker build -t tapline .
docker run --rm -p 8080:8080 -p 9090:9090 \
  -e TAPLINE_API_URL -e TAPLINE_SECRET tapline
```

## Configuration

| Variable                         | Default | Meaning                                                                                               |
| -------------------------------- | ------- | ----------------------------------------------------------------------------------------------------- |
| `TAPLINE_API_URL`                | —       | Receiver base URL, required. Protocol paths are appended to it, so the receiver chooses its own prefix. |
| `TAPLINE_SECRET`                 | —       | Shared HMAC secret, required, at least 32 bytes                                                         |
| `TAPLINE_COMMAND_ADDR`           | `:8080` | Listen address of the command API                                                                       |
| `TAPLINE_HEALTH_ADDR`            | `:9090` | `/healthz`, `/readyz`, `/metrics`                                                                       |
| `TAPLINE_CONNECTIONS_PER_TENANT` | `10`    | Fallback per-tenant limit when the desired state carries no `tenantListenerLimit`                       |
| `TAPLINE_CONNECTIONS_TOTAL`      | `2000`  | Connections per process                                                                                 |
| `TAPLINE_DENY_CIDRS`             | —       | Extra denied networks, comma separated (for example your cluster CIDRs)                                 |
| `TAPLINE_LOG_LEVEL`              | `info`  | `debug`, `info`, `warn`, `error`                                                                        |

See [`.env.example`](.env.example). `/readyz` answers 200 while the desired
state was read within the last two minutes. Prometheus metrics:
`tapline_events_total`, `tapline_connection_errors_total`,
`tapline_connections`, `tapline_api_errors_total`, `tapline_sends_total`.


### Development


```bash
go vet ./...
go test -race ./...
```

Transport tests run against in-process protocol fakes (a Discord-like gateway,
Slack-like Socket Mode, a `getUpdates`-style poll and RSS, an SSE stream, an
go-imap server with IDLE, a mochi MQTT broker). `go build -tags loadtest
./cmd/loadtest` builds a load generator that runs entirely on 127.0.0.1.

## Receiver protocol

The receiver is any HTTP service that implements the endpoints below under
`TAPLINE_API_URL`. All bodies are JSON.

| Call from tapline         | Purpose                                                                                     |
| ------------------------- | ------------------------------------------------------------------------------------------- |
| `GET  /desired?rev=N`     | Long poll (hold up to ~30 s). Answer `{rev, connections: [...]}` when newer than `N`, or 204/304 when unchanged |
| `POST /secrets`           | `{connection, rev}` → `{secrets: {name: value}}`                                            |
| `POST /events`            | `{connection, rev, events: [...], stateAfter}` → `{stored, duplicate, deferred}`            |
| `POST /state`             | `{connection, rev, state}`: persist a cursor without events                                 |
| `POST /status`            | `{statuses: [{connection, status, since, lastEventAt, lastError, ...}]}` (at most every 5 s) |

A desired connection is
`{id, tenantId, rev, description, secretNames, state, createdAt?, tenantListenerLimit?}`.
Answer `409 {"code": "stale_rev"}` to any call for a connection whose revision
is outdated.

The receiver may call tapline's command API (`TAPLINE_COMMAND_ADDR`):

| Route               | Answer                                                                   |
| ------------------- | ------------------------------------------------------------------------ |
| `POST /v1/validate` | `{ok, issues}`: field, code, expected value, example, CEL position       |
| `POST /v1/test`     | Dry run up to 15 s: steps and up to three sample events; no cursor moves |
| `POST /v1/send`     | `sent`, `not_sent` or `uncertain`; a repeated `requestId` is not resent  |

### Signatures

Both directions are signed with HMAC-SHA256 over the shared secret. Calls from
tapline use the domain `tapline:v1`; commands to tapline use
`tapline-command:v1`. Headers:

```
x-tapline-timestamp: <unix seconds>
x-tapline-nonce:     <16 random bytes, base64url without padding>
x-tapline-signature: v1=<hex HMAC>
```

The signed string is these lines joined with `\n`:

```
<domain>
<timestamp>
<nonce>
<METHOD in upper case>
<URL path without the query, including the TAPLINE_API_URL prefix>
<hex SHA-256 of the raw body>
```

The clock window is 300 s; reject reused nonces within it. Example request:

```http
POST /tapline/events HTTP/1.1
Host: receiver.example.com
Content-Type: application/json
x-tapline-timestamp: 1766000000
x-tapline-nonce: 3q2-7wAAAAAAAAAAAAAAAA
x-tapline-signature: v1=<hex>

{"connection":"c1","rev":3,"events":[{"specversion":"1.0","id":"update:42","source":"listener/c1","type":"update","time":"2026-01-01T00:00:00Z","data":{}}],"stateAfter":{"offset":43}}
```

Verifying it in Python:

```python
import hashlib, hmac, time

def valid(secret: bytes, domain: str, method: str, path: str, headers, body: bytes) -> bool:
    ts, nonce = headers["x-tapline-timestamp"], headers["x-tapline-nonce"]
    sig = headers["x-tapline-signature"].removeprefix("v1=")
    if abs(time.time() - int(ts)) > 300:
        return False
    signed = "\n".join([domain, ts, nonce, method.upper(), path, hashlib.sha256(body).hexdigest()])
    want = hmac.new(secret, signed.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(want, sig)  # then reject the nonce if already seen
```

## Security

- **Public addresses only (SSRF guard).** Every name is resolved once, every
  resolved address is checked, and the socket connects to exactly the checked
  address (no DNS rebinding window); redirects and `resume_url`s are checked
  the same way. Refused: private networks, loopback, link-local and cloud
  metadata addresses, CGNAT, `localhost`, `*.local`, `*.internal`, `*.svc`, and
  any extra CIDRs from `TAPLINE_DENY_CIDRS`. Proxies from the environment are
  ignored.
- **Ports and schemes.** Ports 443, 993, 8443 and 8883; port 143 only for IMAP
  with mandatory STARTTLS. Schemes `https`, `wss`, `imaps`, `mqtts`.
  Credentials in URLs are refused (use headers and secrets).
- **Limits per connection.** Messages up to 1 MiB, 120 events per minute, a
  delivery queue of 1000 events; connections per tenant and in total are
  configurable.
- **Redaction.** Secret values and URL queries are removed from error messages,
  statuses and logs. Metrics carry transports and codes only.

## FAQ

**Does tapline store events?** No. Durability lives in the receiver.

**Can I get duplicates?** Yes, after a network error or 5xx a batch is retried.
Deduplicate by event id.

**Can it reach my internal network?** No. Private, loopback and link-local
addresses are refused; see [Security](#security).

**How does it learn which connections to hold?** It long-polls `GET /desired` on
the receiver and holds exactly the listed connections.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report vulnerabilities as described in
[SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
