# Event Ledger

A two-service system that ingests financial transaction events from unreliable upstream sources.
Events may arrive **out of chronological order** and may be **delivered more than once**; the
system produces correct balances and correct event listings in both cases.

This is the **orchestration repo**: it holds the `docker-compose.yml` that runs the whole system
from prebuilt images, plus this system-level overview. Each service is built, versioned, and
deployed independently from its own repository.

## Repositories

| Repo | Role | Image |
|---|---|---|
| [`event-gateway`](https://github.com/natvishnu/event-gateway) | Public API — validates, dedupes, stores and forwards events | `ghcr.io/natvishnu/event-gateway` |
| [`account-service`](https://github.com/natvishnu/account-service) | Internal API — balances and transaction history | `ghcr.io/natvishnu/account-service` |
| `event-ledger` (this repo) | Orchestration — `docker-compose.yml` + system docs | — |

- **`event-gateway`** — the public API. Validates input, enforces idempotency, stores every event,
  and forwards transactions to the Account Service. Owns its own in-memory H2 database.
- **`account-service`** — an internal API. Maintains account balances and transaction history.
  Owns a **separate** in-memory H2 database and is never exposed to external clients.

---

## Table of contents

- [Architecture](#architecture)
- [How the core requirements are met](#how-the-core-requirements-are-met)
- [API reference](#api-reference)
- [Data model](#data-model)
- [Resiliency](#resiliency)
- [Graceful degradation](#graceful-degradation)
- [Observability and tracing](#observability-and-tracing)
- [Prerequisites](#prerequisites)
- [Running the system](#running-the-system)
- [Publishing images](#publishing-images)
- [Trying it out](#trying-it-out)
- [Configuration](#configuration)
- [Tests](#tests)
- [Design notes and trade-offs](#design-notes-and-trade-offs)

---

## Architecture

```
                        ┌────────────────────────────────────────────┐
   client               │              event-gateway  :8080           │
     │                  │                                              │
     │  POST /events    │  1. validate (400 on bad input)             │
     ├─────────────────▶│  2. reject duplicate eventId (409)          │
     │                  │  3. persist event   → status PENDING         │
     │                  │  4. call Account Service (resilient client)  │
     │                  │       success   → APPLIED  (201)             │
     │                  │       down      → PENDING  (503)             │
     │                  │       4xx       → FAILED   (422)             │
     │                  │  5. @Scheduled sweep retries PENDING events  │
     │                  │                                              │
     │  GET /events/... │  served from the gateway's OWN H2 (always up)│
     │  GET /accounts/  │  resilient proxy → 503 if account down       │
     │      {id}/balance│                                              │
     └──────────────────┴───────────────────┬──────────────────────────┘
                                             │ synchronous REST
                                             │ + W3C `traceparent` header
                                             ▼
                        ┌────────────────────────────────────────────┐
                        │            account-service  :8081            │
                        │  POST /accounts/{id}/transactions            │
                        │       (idempotent on eventId)                │
                        │  GET  /accounts/{id}/balance                 │
                        │  GET  /accounts/{id}                         │
                        │  balance = Σ CREDIT − Σ DEBIT               │
                        │  its own in-memory H2 (no shared state)      │
                        └────────────────────────────────────────────┘
```

**Request lifecycle for `POST /events`:**

1. The gateway validates the body. Invalid input never reaches the database or the downstream call.
2. It checks for an existing `eventId`. If present, the request is a duplicate and the original
   event is returned with `409 Conflict`.
3. The event is **persisted first** (status `PENDING`). This guarantees idempotency and keeps the
   read endpoints working even if the downstream call fails.
4. The gateway calls the Account Service through a Resilience4j-wrapped client. The outcome sets the
   final status: `APPLIED`, `PENDING` (service unavailable), or `FAILED` (permanent rejection).
5. A scheduled background job re-applies any `PENDING` events until they succeed, so nothing is lost
   during an outage.

---

## How the core requirements are met

| Requirement | Approach |
|---|---|
| **Idempotency** | The client-supplied `eventId` is the **primary key** in *both* services. The gateway returns `409` with the original event on a repeat submission. Even if a retry reaches the Account Service twice, applying is idempotent (the transaction row is keyed by `eventId`), so a balance is never double-counted. |
| **Out-of-order tolerance** | Event listings are sorted by **`eventTimestamp`** (business time), never by arrival time. The balance is a **commutative sum** of signed amounts, so arrival order cannot change the final balance. No event is ever rejected for arriving late. |
| **Balance computation** | `balance = Σ CREDIT − Σ DEBIT`, maintained incrementally as each transaction is applied. |
| **Validation** | Bean Validation on the request DTOs enforces: `eventId` and `accountId` non-blank, `amount` strictly positive, `type ∈ {CREDIT, DEBIT}`, and `eventTimestamp` present. Unknown transaction types and malformed JSON return `400` with a descriptive message. |

---

## API reference

### Event Gateway (public, port 8080)

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/events` | Submit a transaction event |
| `GET`  | `/events/{id}` | Retrieve a single event by its `eventId` |
| `GET`  | `/events?account={accountId}` | List an account's events, ordered by `eventTimestamp` (ascending) |
| `GET`  | `/accounts/{accountId}/balance` | Resilient proxy to the Account Service balance (see note below) |
| `GET`  | `/health` | Service status plus a database-connectivity probe |

> **Note on the balance endpoint.** The Account Service is internal, so external clients cannot call
> it directly. Because balance queries must *degrade cleanly* when the Account Service is down, the
> gateway exposes a thin, resilient proxy at `GET /accounts/{accountId}/balance`. It returns `503`
> when the Account Service is unreachable and propagates a `404` when the account does not exist.

**`POST /events` — request body**

```json
{
  "eventId": "evt-0001",
  "accountId": "acc-42",
  "type": "CREDIT",
  "amount": 100.00,
  "eventTimestamp": "2026-07-13T10:00:00Z"
}
```

| Field | Type | Rules |
|---|---|---|
| `eventId` | string | required, non-blank, unique (idempotency key) |
| `accountId` | string | required, non-blank |
| `type` | enum | required, `CREDIT` or `DEBIT` |
| `amount` | decimal | required, strictly greater than 0 |
| `eventTimestamp` | ISO-8601 instant | required |

**`POST /events` — responses**

| Status | Meaning | Body |
|---|---|---|
| `201 Created` | Stored **and** applied to the balance | the event, `status: APPLIED` |
| `503 Service Unavailable` | Stored, but the Account Service is unavailable | the event, `status: PENDING`, plus a message. It will be applied automatically by background reconciliation — no data loss. |
| `409 Conflict` | Duplicate `eventId` | the **original** stored event (unchanged) |
| `400 Bad Request` | Validation failure | error object listing the offending fields |
| `422 Unprocessable Entity` | The Account Service permanently rejected it (a 4xx) | the event, `status: FAILED` |

**Example success response (`201`):**

```json
{
  "eventId": "evt-0001",
  "accountId": "acc-42",
  "type": "CREDIT",
  "amount": 100.00,
  "eventTimestamp": "2026-07-13T10:00:00Z",
  "status": "APPLIED",
  "receivedAt": "2026-07-13T10:00:01.123Z",
  "appliedAt": "2026-07-13T10:00:01.187Z"
}
```

**Example validation error (`400`):**

```json
{
  "timestamp": "2026-07-13T10:00:01.050Z",
  "status": 400,
  "error": "Bad Request",
  "message": "Validation failed",
  "violations": [
    { "field": "amount", "message": "amount must be greater than zero" }
  ]
}
```

### Account Service (internal, port 8081)

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/accounts/{accountId}/transactions` | Apply a transaction to an account (idempotent on `eventId`) |
| `GET`  | `/accounts/{accountId}/balance` | Current balance |
| `GET`  | `/accounts/{accountId}` | Balance plus recent transactions and counts |
| `GET`  | `/health` | Service status plus a database-connectivity probe |

**`POST /accounts/{accountId}/transactions` — request body**

```json
{
  "eventId": "evt-0001",
  "type": "CREDIT",
  "amount": 100.00,
  "eventTimestamp": "2026-07-13T10:00:00Z"
}
```

**Response (`200`):**

```json
{ "accountId": "acc-42", "eventId": "evt-0001", "balance": 100.00, "duplicate": false }
```

`duplicate` is `true` when the `eventId` had already been applied — in that case the balance is
returned unchanged and no new transaction is recorded.

---

## Data model

**Gateway — `events`**

| Column | Notes |
|---|---|
| `event_id` (PK) | client-supplied idempotency key |
| `account_id`, `type`, `amount`, `event_timestamp` | the submitted event |
| `status` | `PENDING` / `APPLIED` / `FAILED` |
| `received_at`, `applied_at` | gateway timestamps |
| `apply_attempts`, `last_error` | reconciliation bookkeeping |

**Account Service — `accounts`**

| Column | Notes |
|---|---|
| `account_id` (PK) | created on first transaction |
| `balance` | running net balance |
| `created_at`, `updated_at`, `version` | audit + optimistic-lock guard |

**Account Service — `transactions`**

| Column | Notes |
|---|---|
| `event_id` (PK) | same id as the gateway event; makes apply idempotent |
| `account_id`, `type`, `amount`, `event_timestamp`, `applied_at` | the applied transaction |

Both databases are in-memory H2 instances, one per service, with no shared state — the two services
are fully independent processes communicating only over REST.

---

## Resiliency

The gateway wraps its call to the Account Service with **Resilience4j**, layering three patterns
that all target the same failure mode:

1. **Timeout** — connect/read timeouts on the `RestClient` (defaults: 2s connect, 3s read). A slow or
   dead service fails fast instead of tying up gateway threads.
2. **Retry with exponential backoff** — up to 3 attempts (`500ms`, then `1s`) on *transient* failures
   (5xx responses and connection errors). Absorbs brief blips without retrying forever. Permanent
   `4xx` responses are never retried.
3. **Circuit breaker** — after repeated failures (≥ 50% over a sliding window of 10 calls) the
   circuit **opens** for 10 seconds, so the gateway stops hammering a downed service and fails fast.
   It then transitions to half-open and probes with a few calls before closing again.

**Why all three, and why this order.** A timeout alone still makes every request wait out the full
timeout; retry alone can amplify load on a struggling service; a circuit breaker alone does nothing
for the *first* transient hiccup. Layered together they degrade gracefully: brief errors are absorbed
by retry, sustained outages trip the breaker, and the client always receives a prompt, meaningful
`503` rather than a hang or a `500`.

The `fallbackMethod` is placed on the **outermost** aspect (`@Retry`) so that retries execute against
the live call first; only after retries are exhausted (or the circuit is open) does the fallback run,
translating the failure into a single `AccountServiceUnavailableException` (surfaced as `503`).
Genuine `4xx` responses bypass retry/breaker entirely and surface as an `AccountClientException`.

Circuit-breaker state and metrics are exposed through `/actuator/health`,
`/actuator/circuitbreakers`, and `/actuator/metrics`.

---

## Graceful degradation

When the Account Service is unavailable, the gateway behaves predictably instead of hanging or
returning `500`:

| Operation | Behaviour |
|---|---|
| `POST /events` | Returns **`503`**; the event is stored `PENDING` and retried in the background until applied. |
| `GET /events/{id}` | **Works** — served entirely from the gateway's own database. |
| `GET /events?account=...` | **Works** — served entirely from the gateway's own database. |
| `GET /accounts/{id}/balance` | Returns a clear **`503`** indicating the Account Service is unreachable. |

The background reconciliation job (`EventRetryScheduler`) periodically re-applies `PENDING` events.
It retries indefinitely until each event is applied, guaranteeing eventual consistency once the
Account Service recovers.

---

## Observability and tracing

**Distributed tracing.** Tracing is built on Micrometer Tracing with the OpenTelemetry bridge.
A trace id is generated for each incoming gateway request and propagated to the Account Service as
the W3C `traceparent` HTTP header, so a single client request produces one shared trace id across
both services, visible in both services' logs.

> **Implementation note.** Trace propagation is driven by an explicitly registered W3C propagator
> (`W3CTraceparentPropagator`, wired as the primary `Propagator` bean in both services). This is
> deliberate: the propagator that ships auto-configured in this dependency set resolves to a no-op
> (it advertises no propagation fields), which means spans would be created and logged but the
> `traceparent` header would never be written to or read from HTTP requests. The custom propagator
> makes Micrometer's sender and receiver tracing handlers actually inject and extract the header, so
> the trace continues across the network hop. The gateway's `RestClient` additionally injects the
> header via an interceptor as a deterministic guarantee.

**Structured logging.** Both services log JSON (via `logstash-logback-encoder`). Every line carries
`service`, `timestamp`, `level`, `message`, and — when a trace is active — `traceId` and `spanId`.

Example (a transaction applied by the Account Service, showing the shared trace id):

```json
{
  "timestamp": "2026-07-13T16:27:44.639Z",
  "level": "INFO",
  "logger": "com.eventledger.account.service.AccountService",
  "message": "Applied transaction: eventId=e3 account=acc-balance type=DEBIT amount=30.00 newBalance=120.0000",
  "service": "account-service",
  "traceId": "b231e0ee049c444c78c95dc2a493eb90",
  "spanId": "6d64a7b0a5dcbc5d"
}
```

**Metrics.** Micrometer with a Prometheus registry exposes metrics at `/actuator/prometheus`.
Custom metrics:

- `gateway.events.submitted{outcome=applied|pending|failed|duplicate}` — events processed by outcome.
- `account.transactions.applied{type=CREDIT|DEBIT, duplicate=true|false}` — transactions applied.

Circuit-breaker, HTTP, JVM, and datasource metrics are exposed as well.

**Health.** Each service exposes `GET /health` returning service status and a real database
connectivity probe (returns `503` if the database is unreachable). Spring Boot's
`/actuator/health` is also available.

---

## Prerequisites

- **Docker / Docker Compose** to run the system from images (this repo).
- To build the images or run a service from source, that service's repo needs **JDK 21** and
  **Maven 3.9+** (see each service repo's README).

No databases or other infrastructure need to be provisioned — each service uses an embedded
in-memory database created on startup.

---

## Running the system

This repo runs the system from **prebuilt images** — no source checkout required.

```bash
# 1. (first time) choose your registry/tag
cp .env.example .env          # edit REGISTRY / IMAGE_TAG if needed

# 2. pull + start both services
docker compose up
```

- Gateway: <http://localhost:8080>
- Account Service: <http://localhost:8081>

The gateway waits for the Account Service to report healthy before starting. Stop with `Ctrl+C`,
then `docker compose down`.

> The images must exist in the configured registry first. If you have not published them yet, see
> [Publishing images](#publishing-images), or build a service locally from its own repo.

---

## Publishing images

Each service is built and published from **its own repository**, independently. From a checkout of a
service repo:

```bash
# event-gateway repo
docker build -t ghcr.io/natvishnu/event-gateway:latest .
docker push  ghcr.io/natvishnu/event-gateway:latest

# account-service repo
docker build -t ghcr.io/natvishnu/account-service:latest .
docker push  ghcr.io/natvishnu/account-service:latest
```

(Authenticate first with `docker login ghcr.io`, using a GitHub token that has `write:packages`.)

Then run `docker compose up` from this repo. Set `IMAGE_TAG` in `.env` to pin a specific version
(e.g. a git SHA or a release tag) rather than `latest`.

> Because each service publishes its own image, they can be deployed independently to any container
> host — this compose file is one way to run them together (local dev / demo / review).

---

## Trying it out

```bash
# Submit an event
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"evt-1","accountId":"acc-1","type":"CREDIT","amount":100.00,"eventTimestamp":"2026-07-13T10:00:00Z"}'

# Duplicate submission -> 409 with the original event
curl -i -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"evt-1","accountId":"acc-1","type":"CREDIT","amount":100.00,"eventTimestamp":"2026-07-13T10:00:00Z"}'

# Out-of-order debit (earlier timestamp, later arrival)
curl -s -X POST http://localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"eventId":"evt-2","accountId":"acc-1","type":"DEBIT","amount":30.00,"eventTimestamp":"2026-07-13T09:00:00Z"}'

# Events for the account, ordered by eventTimestamp
curl -s "http://localhost:8080/events?account=acc-1"

# Balance via the gateway proxy  (100 - 30 = 70)
curl -s http://localhost:8080/accounts/acc-1/balance

# Health
curl -s http://localhost:8080/health
curl -s http://localhost:8081/health
```

---

## Configuration

The compose file reads these from `.env` (see `.env.example`):

| Variable | Default | Notes |
|---|---|---|
| `REGISTRY` | `ghcr.io/natvishnu` | Registry + namespace the images live under |
| `IMAGE_TAG` | `latest` | Image tag to run |

Per-service settings (ports, timeouts, retry interval, `ACCOUNT_SERVICE_URL`) are documented in each
service repo's README. The gateway container is pointed at the Account Service via
`ACCOUNT_SERVICE_URL=http://account-service:8081` on the shared compose network.

---

## Tests

Tests live in each service repo and run with the standard command:

```bash
# in the event-gateway repo
mvn test

# in the account-service repo
mvn test
```

**Coverage (20 tests total, all passing):**

**Account Service**
- Net balance computation (`Σ CREDIT − Σ DEBIT`).
- Idempotency: re-submitting the same `eventId` does not double-apply.
- Out-of-order tolerance: applying an earlier-timestamped event after a later one yields the same
  balance; recent transactions come back ordered by `eventTimestamp`.
- Validation: zero amount, negative amount, unknown type → `400`; unknown account → `404`.

**Event Gateway**
- Full Gateway → Account flow via a stand-in Account Service: apply, retrieve, chronological listing.
- Idempotency: duplicate `eventId` → `409` with the original event, not forwarded again.
- Validation: zero amount, unknown type, missing `accountId` → `400`.
- **Trace propagation**: the outbound call carries a W3C `traceparent` header.
- **Resiliency**: `POST` returns `503` and stores `PENDING` while the service is down; reads keep
  working; the **circuit breaker opens** under repeated failure; the balance proxy returns `503`;
  and a `PENDING` event is **reconciled to `APPLIED`** once the service recovers.

---

## Design notes and trade-offs

- **`503` + `PENDING` on `POST /events`.** The event is always persisted *before* the downstream call,
  so idempotency and the read endpoints keep working during an outage. The client receives an honest
  `503`, and background reconciliation guarantees the balance catches up — eventual consistency
  without losing events. (A resubmission during the outage returns `409` with the stored `PENDING`
  event, consistent with the idempotency contract.)

- **Bounded synchronous retry, unbounded background reconciliation.** The per-request path retries a
  small, bounded number of times (so a single request never hangs), while the background job keeps
  retrying `PENDING` events until they are applied (so nothing is lost during a longer outage).

- **Overdrafts are allowed** (a balance may go negative). This keeps the balance a commutative sum of
  signed amounts, which is exactly what out-of-order arrival requires — the final balance is
  independent of the order in which events are received.

- **Separate databases and repositories.** Each service has its own in-memory H2 instance, its own
  image, and its own repository, so they are genuinely independent and independently deployable.

- **Explicit trace propagator.** See the note under
  [Observability and tracing](#observability-and-tracing): propagation is wired explicitly rather
  than relying on the auto-configured propagator, which resolves to a no-op in this dependency set.
