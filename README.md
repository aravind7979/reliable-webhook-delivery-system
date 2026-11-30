# Reliable Webhook Delivery Engine

A high-throughput, fault-tolerant event delivery backend built with **Python (FastAPI)** and **PostgreSQL**. Engineered to reliably deliver webhooks to external endpoints with strict persistence, atomic concurrency control, exponential backoff retries, cryptographic integrity, and comprehensive audit history.

---

## 📺 Live Video Demos & Testing Walkthroughs
* 🎥 **[Video Demo 1: Event Ingestion & Asynchronous Worker Dispatching](https://youtu.be/yHnYaw9pSJM)**
* 🎥 **[Video Demo 2: Failure Handling, Exponential Retries & Cryptographic HMAC-SHA256 Verification](https://youtu.be/xuQ-KFZUY24)**

---

## 📌 Architecture Overview

In distributed architectures, directly dispatching webhooks inside an incoming HTTP request cycle is an anti-pattern: slow external endpoints exhaust connection pools and risk request timeouts. 

This engine decouples **event ingestion** from **event dispatching** using an asynchronous transactional outbox and background polling worker architecture.

```
 ┌─────────────────┐
 │   Client App    │
 └────────┬────────┘
          │ 1. POST /events
          ▼
 ┌─────────────────────────────────────────────────────────┐
 │               FastAPI Ingestion Layer                   │
 │  • Pydantic input validation                            │
 │  • Persists event with status='pending' (< 10ms latency)│
 │  • Returns HTTP 202 Accepted                            │
 └────────┬────────────────────────────────────────────────┘
          │ 2. Writes record
          ▼
 ┌─────────────────────────────────────────────────────────┐
 │                  PostgreSQL Database                    │
 │  • events (payloads, state, retry timestamps)           │
 │  • delivery_attempts (audit logs, latency, errors)      │
 │  • Composite Index: (status, next_retry_at)             │
 └────────▲────────────────────────────────────────────────┘
          │ 3. Atomic Claim: SELECT ... FOR UPDATE SKIP LOCKED
          │ 5. Updates status ('delivered' / 'failed' / 'dead')
          │    & records execution telemetry
 ┌────────┴────────────────────────────────────────────────┐
 │               Background Worker Daemon                  │
 │  • Continuous non-blocking polling                      │
 │  • HMAC-SHA256 signature generation                     │
 │  • HTTP client execution with strict timeout            │
 └────────┬────────────────────────────────────────────────┘
          │ 4. HTTP POST with cryptographic signature
          ▼
 ┌─────────────────────────────────────────────────────────┐
 │              External Webhook Receiver                  │
 └─────────────────────────────────────────────────────────┘
```

---

## 🚀 Key Engineering Highlights

### 1. Atomic Job Claiming & Concurrency Control
When scaling to multiple worker processes, naive queries like `UPDATE events SET status = 'processing' WHERE status = 'pending'` cause severe race conditions and duplicate webhook deliveries.
* This engine implements **PostgreSQL's `SELECT ... FOR UPDATE SKIP LOCKED`**.
* Multiple concurrent workers lock and claim independent pending jobs in a single atomic transaction without blocking one another or waiting on locked rows.

### 2. Exponential Backoff & Retry Mechanism
External servers fail due to transient network partitions, rate limits, or server restarts. The engine enforces a deterministic retry backoff schedule:
* **Attempt 1:** Immediate
* **Attempt 2:** +30 seconds
* **Attempt 3:** +5 minutes
* **Attempt 4:** +30 minutes
* **Terminal Failure:** Moved to `dead` state (Dead Letter Queue pattern).

### 3. Cryptographic Payload Verification (HMAC-SHA256)
To protect receivers from spoofing, payload tampering, and replay attacks, every outgoing HTTP dispatch includes:
* `X-Signature-256`: Hex-encoded HMAC-SHA256 signature generated using a shared secret.
* `X-Timestamp`: UTC timestamp incorporated into the signature payload to prevent replay attacks.

### 4. Comprehensive Audit Trail & Observability
Every single outbound HTTP call is recorded in the `delivery_attempts` table, capturing:
* Attempt sequence number
* HTTP response status code
* Execution duration in milliseconds (`duration_ms`)
* Truncated response body
* Error classification (e.g., DNS resolution failure, connection timeout, 5xx server error)

---

## 🔄 Event Lifecycle State Machine

```
              ┌───────────┐
              │  pending  │
              └─────┬─────┘
                    │ Worker claims job
                    ▼
              ┌───────────┐
              │processing │
              └─────┬─────┘
                    │
         ┌──────────┴──────────┐
         │ HTTP Request Result │
         ▼                     ▼
   [HTTP 2xx Success]     [Error / 4xx / 5xx]
         │                     │
         ▼                     ▼
   ┌───────────┐        Attempts < Max?
   │ delivered │        ├─ YES ──► [status = 'failed', backoff next_retry_at]
   └───────────┘        └─ NO  ──► ┌────────┐
                                   │  dead  │
                                   └────────┘
```

---

## 🗄️ Relational Schema Design

### `events` Table
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `VARCHAR(36)` | Primary Key (UUID v4) |
| `destination_url` | `TEXT` | Target webhook URL |
| `payload` | `JSONB` | Structured JSON event body |
| `status` | `VARCHAR(20)` | `pending`, `processing`, `delivered`, `failed`, `dead` |
| `attempts` | `INT` | Current count of attempted deliveries |
| `max_attempts` | `INT` | Threshold before transitioning to `dead` (default: 4) |
| `next_retry_at` | `TIMESTAMPTZ` | Eligibility timestamp for polling worker |
| `created_at` | `TIMESTAMPTZ` | Timestamp when event was ingested |
| `updated_at` | `TIMESTAMPTZ` | Timestamp of latest state change |

* **Index:** `CREATE INDEX idx_events_claimable ON events (status, next_retry_at);`

### `delivery_attempts` Table
| Column | Type | Description |
| :--- | :--- | :--- |
| `id` | `VARCHAR(36)` | Primary Key (UUID v4) |
| `event_id` | `VARCHAR(36)` | Foreign Key referencing `events.id` (ON DELETE CASCADE) |
| `attempt_number` | `INT` | 1, 2, 3, 4 |
| `status_code` | `INT` | HTTP status code (or NULL on network fault) |
| `response_body` | `TEXT` | Truncated response payload for debugging |
| `error_message` | `TEXT` | Network error diagnostics / timeout details |
| `duration_ms` | `INT` | End-to-end request latency |
| `attempt_outcome` | `VARCHAR(20)` | `success` or `failure` |
| `created_at` | `TIMESTAMPTZ` | Timestamp of attempt |

---

## 📡 API Specification

### 1. Ingest Webhook Event
* **Endpoint:** `POST /events`
* **Response Status:** `202 Accepted`
* **Request Body:**
```json
{
  "destination_url": "https://api.partner.com/webhooks/orders",
  "payload": {
    "order_id": "ord_987654",
    "amount": 129.50,
    "currency": "USD",
    "event": "order.completed"
  }
}
```
* **Response Body:**
```json
{
  "id": "e4b2d184-7a32-4d2a-8c9e-5e7b25a34e02",
  "status": "pending",
  "message": "Event queued for delivery"
}
```

### 2. List Events
* **Endpoint:** `GET /events`
* **Response Status:** `200 OK`
* Retrieves the 50 most recent events with their current delivery lifecycle states.

### 3. Retrieve Event & Delivery History
* **Endpoint:** `GET /events/{id}`
* **Response Status:** `200 OK`
* Returns the complete event record paired with an ordered audit log of all delivery attempts, including latency and failure diagnostics.

---

## 🛠️ Environment Setup

This project uses PostgreSQL for persistent storage of webhook events and delivery attempts.

1. Clone the repository:
   ```bash
   git clone https://github.com/<your-username>/reliable-webhook-delivery-system.git
   cd reliable-webhook-delivery-system
   ```

2. Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```

3. Update the `DATABASE_URL` inside `.env` with your PostgreSQL connection details.

   **Note:** `.env.example` is a configuration template. Do not modify it with your actual credentials. Configure your local `.env` file instead.

4. Install Python dependencies:
   ```bash
   cd backend
   python -m venv venv
   source venv/bin/activate  # On Windows: .\venv\Scripts\activate
   pip install -r requirements.txt
   ```

5. Run the API Server:
   ```bash
   uvicorn main:app --reload
   ```
   * Interactive Swagger UI: `http://127.0.0.1:8000/docs`

6. Run the Background Delivery Worker:
   ```bash
   python worker.py
   ```

---

## 🔬 Distributed Systems & Engineering Trade-Offs

* **At-Least-Once Delivery Guarantee:** Distributed networks cannot mathematically guarantee exactly-once delivery across unreliable networks. This system guarantees *at-least-once* delivery and requires webhook consumers to implement idempotency using the unique `X-Event-ID` header.
* **Lease Expiration / Stale-Processing Recovery:** If a worker process abruptly crashes while delivering an event (e.g., OOM kill, machine restart), the event is not lost. The system incorporates a lease check: events in `processing` state for longer than 5 minutes without an update are automatically reclaimed.
* **Driver Portability:** Uses pure-Python `pg8000` with connection pooling, bypassing native C-extension dependencies (`libpq`) to ensure zero-friction deployment across heterogeneous OS and container environments.
