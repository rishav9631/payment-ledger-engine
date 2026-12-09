# 💰 Payment Ledger Engine — High-Throughput Distributed Double-Entry Ledger & Queue-First Ingress Pipeline

> **A production-grade, distributed double-entry financial ledger and queue-first payment ingress engine engineered for zero data loss, strict 1-minute expiration gates, high-concurrency burst absorption, and real-time observability.**

[![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.3-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Kafka KRaft](https://img.shields.io/badge/Apache%20Kafka-3.8%20(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![NGINX](https://img.shields.io/badge/NGINX-1.27-009639?logo=nginx&logoColor=white)](https://nginx.org/)
[![Prometheus](https://img.shields.io/badge/Prometheus-2.54-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Grafana](https://img.shields.io/badge/Grafana-11.2-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Kafbat UI](https://img.shields.io/badge/Kafbat%20UI-Latest-00ADD8?logo=apachekafka&logoColor=white)](https://github.com/kafbat/kafka-ui)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

---

## 🌐 Live Deployment (Oracle Cloud Always Free ARM64 — `ap-mumbai-1`)

Running 24/7 on a **2 OCPU / 12 GB RAM `VM.Standard.A1.Flex`** instance (`140.245.10.47`) with a continuous 1-minute keepalive heartbeat daemon:

| Service | Live URL | Notes |
| :--- | :--- | :--- |
| **Interactive Workbench & Load Tester** | [http://140.245.10.47:5000](http://140.245.10.47:5000) | Dynamic 1–5 node cluster scaling, live charts & sandbox |
| **Payment Ingress API (NGINX Gateway)** | [http://140.245.10.47:8088/health](http://140.245.10.47:8088/health) | `POST http://140.245.10.47:8088/api/v1/transfers` |
| **Grafana Dashboards** | [http://140.245.10.47:3005](http://140.245.10.47:3005) | `admin` / `admin` (Ledger, SLA/SLO, SOS War-Room, Anomaly) |
| **Kafbat Kafka UI** | [http://140.245.10.47:8089](http://140.245.10.47:8089) | Live KRaft topics, 6 partitions, consumer lag |
| **Prometheus Metrics Engine** | [http://140.245.10.47:9090](http://140.245.10.47:9090) | Scraping cluster controller `:8080/actuator/prometheus` |

---

## 📝 Engineering Write-Up: Problem, Iterative Design & Cloud Provisioning

### 1. Problem Statement
Financial ledgers fail under burst concurrency in four predictable ways: **double-spends** from concurrent retries, **deadlocks** when two opposing transfers lock the same pair of accounts in reverse order, **database connection pool exhaustion** when synchronous HTTP handlers wait on row locks, and **silent transaction loss** or **stale settlement** when queues back up past the client's timeout window.

### 2. Iterative Engineering Approach
1. **Iteration 1 — ACID Double-Entry Core & Deadlock-Free Distributed Locks (`TransferService.java`, `RedissonConfig.java`)**
   - Modeled every transfer as immutable `DEBIT` + `CREDIT` ledger entries inside an ACID PostgreSQL transaction with pessimistic row locking (`SELECT ... FOR UPDATE`).
   - Eliminated distributed deadlocks across cluster instances using **Redisson (`RLock`)** backed by Redis (`account-lock:<id>`), always acquiring source and target account locks in **lexicographically sorted order** (`5s` wait, `30s` lease).
2. **Iteration 2 — Redis Idempotency & Transactional Outbox (`IdempotencyFilter.java`, `OutboxPublisher.java`)**
   - Added a `OncePerRequestFilter` enforcing `Idempotency-Key` via **Redis `SETNX`** (`setIfAbsent` with 24h TTL) to deduplicate retries and immediately return the cached response (`HTTP 200`, `isReplay: true`) without re-executing balances.
   - Persisted `outbox_events` atomically alongside ledger entries and published them asynchronously to Kafka via `OutboxPublisher`.
3. **Iteration 3 — Queue-First Shock Absorber (NGINX + Kafka KRaft)**
   - Placed **NGINX** (`5,000 r/s` rate zone, `10,000` burst, `X-Request-Timestamp` injection) in front of the cluster and switched ingress to synchronous **`acks=all`** Kafka persistence into a 6-partition `payment-requests` topic (`HTTP 202` in `< 5 ms`, or fail-fast `503` if Kafka is down).
   - Configured 6 parallel settlement consumers (`enable.auto.commit=false`), a Dead Letter Queue (`payment-requests-dlq`), and a **3-checkpoint 60-second expiration pipeline** (`408` gateway reject, worker expiry gate, `120s` Kafka topic retention).
4. **Iteration 4 — Dynamic Cluster Scaling & Observability**
   - Built an interactive Python cluster controller ([server.py](server.py)) and dashboard ([dashboard.html](dashboard.html)) to scale between 1 and 5 upstream nodes (`:8081–:8085`) with zero-downtime `nginx -s reload`, feeding Prometheus histograms and pre-provisioned Grafana SLA/Anomaly dashboards.

### 3. Capturing Always-Free Oracle Cloud ARM64 via Micro VM Daemon
- **The Challenge**: Oracle Cloud's `ap-mumbai-1` region has only a single Availability Domain (`AD-1`), where Always Free ARM64 (`VM.Standard.A1.Flex`) capacity is heavily contested (`500 Out of host capacity`), rapid retries trigger `429 TooManyRequests`, and local provisioning scripts pause whenever a laptop sleeps.
- **The Solution**: We first provisioned an Always Free AMD Micro VM (`VM.Standard.E2.1.Micro`, `1 GB RAM + 1 GB swap`) as a 24/7 cloud bastion running a `systemd` Python OCI SDK daemon (`arm-provisioner.service`). The daemon alternated `2 OCPU / 12 GB` and `1 OCPU / 6 GB` launch probes with a strict **60-second cooldown** (zero `429` penalties) until it automatically captured a full **2 OCPU / 12 GB ARM64** instance during an off-peak window, transferred the bundle, configured `iptables` + Docker Compose, and enabled a 1-minute keepalive cron ([scripts/keepalive-traffic.sh](scripts/keepalive-traffic.sh)) to prevent Oracle's 7-day idle VM reclamation.

### 4. Live Benchmark Metrics (Oracle Cloud ARM64 Cluster)
Measured directly against the live 3-node cluster behind NGINX (`http://140.245.10.47:8088/api/v1/transfers`):

| Benchmark Run | Throughput | Total Requests | Idempotent Replays (Redis) | Failures / 429s | **p95 Latency** | **p99 Latency** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Controlled Burst (10% Replay Ratio)** | `50 req/s` | `500` | `50` (`10.0%`) | `0` / `0` | **`4.5 ms`** | **`6.9 ms`** |
| **Sustained Load Window** | `50 req/s` | `4,732` | `501` (`10.6%`) | `0` / `0` | **`4.8 ms`** | **`5.9 ms`** |

---

## 📸 System in Action

### 1. Dynamic Cluster Scaling & Round-Robin Load Balancing
*Visualizing runtime node scaling (1 to 5 nodes), live traffic distribution, zero-drop burst buffering, and real-time ledger throughput:*

![Dynamic Cluster Scaling & Load Balancer](docs/images/workbench-cluster-scaling.jpg)

### 2. Queue-First Load Ingress & Event Pipeline
*Visualizing high-capacity queue ingress (202 Accepted), double-entry settlement rates, strict 60s expiration gates, and real-time Kafka buffer absorption:*

![Queue-First Ingress Workbench](docs/images/queue-ingress-workbench.png)

### 3. Interactive Architecture & SLA Guide Modal
*Interactive modal detailing the Queue-First Ingress architecture, 3 durability guarantees, strict 1-minute expiration pipeline, and end-to-end data flow:*

![Architecture & SLA Blueprint](docs/images/architecture-sla-modal.png)

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    subgraph Ingress ["1. Ingress & Gatekeeping"]
        Client(["Payment Client / Load Tester"]) -->|"POST /api/v1/transfers"| NGINX["NGINX API Gateway :8088"]
        NGINX -->|"X-Request-Timestamp (msec)<br/>High Burst Zone: 5,000 r/s"| IngestNodes["Ingestion Nodes :8081-:8085<br/>Dynamic Cluster Pool"]
        IngestNodes -->|"Checkpoint A<br/>Stale &gt; 60s?"| Reject408["HTTP 408 Request Timeout"]
    end

    subgraph KafkaBuffer ["2. Queue-First Buffer & Shock Absorber"]
        IngestNodes -->|"acks=all, Synchronous Write"| TopicRequests["Kafka Topic: payment-requests<br/>6 Partitions • TTL 120s"]
        IngestNodes -->|"Immediate Response &lt; 4ms"| Resp202["HTTP 202 Accepted"]
    end

    subgraph Workers ["3. Ledger Execution & Expiration Gate"]
        TopicRequests -->|"Pull messages"| ConsumerPool["Ledger Settlement Workers<br/>group: ledger-execution"]
        ConsumerPool -->|"Checkpoint B<br/>now &gt; expires_at?"| ExpiredGate["Terminal State: EXPIRED"]
        ExpiredGate -->|"Audit Event"| TopicExpired["Kafka: ledger.transfers.expired"]
        ConsumerPool -->|"Valid: now &lt;= expires_at"| SettleTx["Double-Entry Settlement<br/>DEBIT + CREDIT Atomic Write"]
    end

    subgraph Storage ["4. Consistency & Storage Layer"]
        SettleTx -->|"Redisson Lock"| Redis[("Redis Cluster Cache :6379<br/>Distributed Locks & Idempotency")]
        SettleTx -->|"ACID Commit"| Postgres[("PostgreSQL 16 :5432<br/>Immutable LedgerEntries")]
        SettleTx -->|"Outbox Pattern"| OutboxTable[("outbox_events Table")]
    end

    subgraph Streaming ["5. Event Streaming & Auditing"]
        OutboxTable --> TopicCompleted["Kafka: ledger.transfers.completed"]
        OutboxTable --> TopicOutbox["Kafka: ledger.outbox.events"]
        ConsumerPool -->|"Poison Payload"| TopicDLQ["Kafka DLQ: payment-requests-dlq"]
    end

    subgraph Observability ["6. Telemetry & Monitoring"]
        IngestNodes -->|"/actuator/prometheus"| Prom["Prometheus :9090"]
        Prom --> Grafana["Grafana Dashboards :3005<br/>SLA, SOS, Ledger, Anomaly"]
        TopicRequests --> Kafbat["Kafbat UI :8089<br/>Topics, Offsets, Lag, Brokers"]
    end
```

---

## ⚡ The 3 Non-Negotiable Durability Guarantees

In high-concurrency payment architectures, **zero legitimate transactions must be lost** during downstream database contention or burst traffic:

| Guarantee | Mechanism | Zero-Loss Protection |
| :--- | :--- | :--- |
| **1. Synchronous Kafka Acknowledgment (`acks=all`) Before Returning 202** | The Ingestion API never returns `HTTP 202 Accepted` until Kafka confirms disk writes across all in-sync replicas (`future.get(timeout=3.5s)`). | If Kafka is unreachable, the API immediately throws **HTTP 503 Service Unavailable** so the client knows it wasn't accepted and safely retries. |
| **2. Manual Offset Commit Only After DB Persistence** | `enable.auto.commit` is disabled on all settlement consumers. The worker commits Kafka consumer offsets **strictly after** the database write succeeds. | If a worker container crashes mid-execution, Kafka automatically redelivers the uncommitted transaction to another worker. |
| **3. Dead Letter Queue (DLQ) for Poison Messages** | Unprocessable messages (schema corruption, transient failures) are automatically diverted to `payment-requests-dlq` after exponential retry exhaustion. | Poison messages never jam partition consumer lag or vanish without an audit trail. |

---

## ⏱️ Strict 1-Minute Expiration Pipeline

Payment UIs typically display a "Processing" state for at most 60 seconds. Transactions delayed beyond 1 minute are considered stale and must never settle:

1. **Checkpoint A — Pre-Queue Rejection (At Gateway)**:
   - If a delayed network packet arrives with `X-Client-Timestamp` older than 60 seconds, NGINX / Ingestion rejects it immediately with **HTTP 408 Request Timeout** without enqueueing to Kafka.
2. **Checkpoint B — Consumer Expiration Gate (Before Ledger Write)**:
   - When a worker dequeues a message, it verifies `current_utc_ms <= message.expires_at`.
   - **If Expired**: Skips balance alterations, persists terminal `status = EXPIRED` in Redis/Postgres, produces an event to `ledger.transfers.expired`, and commits the offset.
   - **If Valid**: Executes atomic double-entry balance updates, marks `COMPLETED`, produces to `ledger.transfers.completed`, and commits the offset.
3. **Checkpoint C — Kafka Topic Retention Safety Net**:
   - `payment-requests` is configured with `retention.ms=120000` (2 minutes) and `cleanup.policy=delete` to auto-purge stale backlogs during catastrophic outages.

---

## 📊 Live Observability & Telemetry

### 1. Grafana Pre-Provisioned Dashboards (`http://localhost:3005`)

- **Main Double-Entry Ledger Engine**: Real-time TPS, p95/p99 latency percentiles, JVM G1 Eden/Old Gen usage, Kafka record throughput.
- **SLA / SLO Dashboard**: 99.9% Availability SLA Gauge, Error Budget Burndown, Latency budget tracking.
- **SOS War-Room**: Active firing alerts, 429 throttling spikes, 5xx rate tracking, outbox backlog counters.
- **Anomaly Detection**: Latency moving-average divergence, $\Delta$ RPS acceleration spikes, heap exhaustion trajectory.

![Grafana Main Ledger Engine Dashboard](docs/images/grafana-ledger-dashboard.png)

*SLA / SLO Compliance & Error Budget Tracking:*

![Grafana SLA SLO Dashboard](docs/images/grafana-sla-dashboard.png)

### 2. Kafbat UI (`http://localhost:8089`)

- Inspect KRaft single-node broker health (ZooKeeper-less mode).
- Explore topics: `payment-requests` (6 partitions), `ledger.transfers.completed`, `ledger.outbox.events`, `payment-requests-dlq`.
- Live consumer group lag tracking (`ledger-execution-worker-group`, `ledger-audit-consumer-group`, `outbox-cdc-relay-group`).

*Kafka Ingress & Shock Absorber Topics (6 Partitions with 31,000+ messages processed):*

![Kafbat UI Topic Streams & Partitions](docs/images/kafbat-topics.png)

*Parallel Settlement Consumer Groups (6 active worker instances matching 6 partitions in STABLE state):*

![Kafbat UI Consumer Groups](docs/images/kafbat-consumers.png)

---

## 🚀 Quickstart Guide

### 1. Prerequisites
- **Docker & Docker Compose** (Docker Desktop on Windows/macOS/Linux)
- **Python 3.10+** (for the Interactive Workbench & Load Tester)
- **Java 21 & Maven 3.9+** (optional, for standalone Spring Boot development)

### 2. Boot the Infrastructure Stack
Spin up PostgreSQL, Redis, Kafka KRaft, Prometheus, Grafana, Kafbat UI, and NGINX:

```bash
docker compose up -d
```

### 3. Launch the Interactive Load Testing Workbench
Start the multi-threaded cluster controller, dynamic NGINX reconfigurator, and web dashboard:

```bash
python server.py
```

Open your browser to:
👉 **[http://localhost:5000](http://localhost:5000)**

---

## 🎛️ Interactive Workbench Features

| Feature | How It Works | Where to Test |
| :--- | :--- | :--- |
| **Dynamic Cluster Scaling** | Click `1 Node`, `2 Nodes`, `3 Nodes`, `4 Nodes`, or `5 Nodes`. The controller spins up backend nodes on ports `8081-8085` and performs a live zero-downtime hot reload of NGINX upstream (`nginx -s reload`). | Workbench Top Bar (`:5000`) |
| **High-Throughput Burst Test** | Select **Smoke (50 RPS)**, **Queue Burst (200 RPS)**, or **Heavy Stress (500 RPS)**. Observe Kafka absorbing massive request surges with sub-5ms ingress latency. | Load Generator Control |
| **Single Transfer Sandbox** | Send individual transfers, or click **"Replay Last Transfer"** to see Redis idempotency return cached responses (`isReplay: true`) with audit logging. | Bottom Left Sandbox |
| **Direct Gateway Endpoint** | `POST http://localhost:8088/api/v1/transfers` via curl or Postman. | Port `8088` (NGINX) |

---

## 📡 API Reference

### 1. Submit Transfer (Queue-First Ingress)
```bash
curl -X POST http://localhost:8088/api/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{
    "sourceAccountId": "a0000000-0000-0000-0000-000000000001",
    "targetAccountId": "b0000000-0000-0000-0000-000000000002",
    "amount": 250.00,
    "currency": "INR"
  }'
```

**Response (`HTTP 202 Accepted`):**
```json
{
  "transaction_id": "56dfbec6-158c-4822-bd53-10d7281bfdd6",
  "idempotency_key": "a51203cc-9f33-459b-ad2a-89066f9bd4c7",
  "status": "PROCESSING",
  "expires_at": 1794597828.358,
  "expires_in_seconds": 60,
  "queue": "payment-requests",
  "acks": "all",
  "servedBy": "ledger-app-1",
  "message": "Payment accepted into queue-first ingress pipeline (durably persisted with acks=all)"
}
```

### 2. Poll Transaction Settlement State
```bash
curl -X GET http://localhost:8088/api/v1/transfers/56dfbec6-158c-4822-bd53-10d7281bfdd6
```

**Response (`HTTP 200 OK`):**
```json
{
  "transactionId": "56dfbec6-158c-4822-bd53-10d7281bfdd6",
  "status": "COMPLETED",
  "ledgerStatus": "DEBIT_CREDIT_SETTLED",
  "sourceAccount": "a0000000-0000-0000-0000-000000000001",
  "destinationAccount": "b0000000-0000-0000-0000-000000000002",
  "amount": 250.00,
  "currency": "INR",
  "enqueuedAt": "2026-11-13T19:22:48Z",
  "completedAt": "2026-11-13T19:22:48Z"
}
```

### 3. Check Cluster Health
```bash
curl -X GET http://localhost:8088/health
```

---

## 📁 Repository Directory Layout

```
payment-ledger-engine/
├── dashboard.html              # Real-time web workbench & load testing UI
├── server.py                   # Multi-node cluster server, dynamic upstream reloader, Kafka worker
├── docker-compose.yml          # Postgres, Redis, Kafka KRaft, Prometheus, Grafana, Kafbat UI, NGINX
├── Dockerfile                  # Multi-stage optimized Alpine JRE build
├── pom.xml                     # Maven project with Testcontainers & Spring Boot 3.3
├── Jenkinsfile                 # End-to-end CI/CD pipeline
├── nginx/
│   ├── nginx.conf              # Upstream round-robin, timestamp injection, rate-limiting
│   └── Dockerfile              # Lightweight NGINX reverse proxy image
├── observability/
│   ├── alert_rules.yml         # Prometheus alerting rules (SLA breach, latency, error spikes)
│   ├── prometheus.yml          # Metrics scraping config
│   └── grafana/
│       ├── provisioning/       # Automated datasource & dashboard provisioning
│       └── dashboards/         # Ledger, SLA/SLO, SOS War-Room, Anomaly JSON templates
├── docs/
│   └── images/                 # Architecture & dashboard screenshots
└── src/                        # Spring Boot double-entry domain models & services
```

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).
