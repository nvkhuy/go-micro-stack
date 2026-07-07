# Production-Ready Go Microservices Stack

[![Go Version](https://img.shields.io/badge/Go-1.25-blue.svg?style=flat-square&logo=go)](https://go.dev)
[![Gateway](https://img.shields.io/badge/API_Gateway-KrakenD-purple.svg?style=flat-square)](https://www.krakend.io)
[![Message Broker](https://img.shields.io/badge/Broker-Apache_Kafka-black.svg?style=flat-square&logo=apachekafka)](https://kafka.apache.org)
[![Security](https://img.shields.io/badge/Secrets-HashiCorp_Vault-red.svg?style=flat-square&logo=hashicorp)](https://www.vaultproject.io)
[![Observability](https://img.shields.io/badge/Telemetry-OpenTelemetry-blue.svg?style=flat-square&logo=opentelemetry)](https://opentelemetry.io)
[![Database](https://img.shields.io/badge/Database-PostgreSQL-blue.svg?style=flat-square&logo=postgresql)](https://www.postgresql.org)
[![Cache](https://img.shields.io/badge/Cache-Redis-red.svg?style=flat-square&logo=redis)](https://redis.io)

An event-driven microservices architecture in Go instrumented for production-grade resiliency, distributed tracing, and
container-level resource utilization.

---

## 📖 Table of Contents

1. [Architecture Overview](#-architecture-overview)
2. [Tech Stack & Design Decisions](#-tech-stack--design-decisions)
3. [Repository Structure](#-repository-structure)
4. [Resiliency & Security Features](#-resiliency--security-features)
5. [Quickstart (A to Z Local Testing)](#-quickstart-a-to-z-local-testing)
6. [Telemetry & Observability Guide](#-telemetry--observability-guide)

---

## 🏗️ Architecture Overview

The system consists of decoupled Go microservices communicating asynchronously via Apache Kafka. It uses KrakenD as the
entry API Gateway, HashiCorp Vault for secrets management, Redis for idempotency handling, PostgreSQL for database
storage, and the LGTM Stack (Loki, Grafana, Tempo, Prometheus) coupled with OpenTelemetry for comprehensive
observability.

```mermaid
flowchart TD
    Client[Client] -->|POST /api/v1/orders| Gateway[KrakenD API Gateway]
    Gateway -->|Forward POST /orders| OrderService[Order Service]

    subgraph OrderService [Order Service]
        Handler[Order Handler] -->|Query/Lock Idempotency| Redis[(Redis Cache)]
        Handler -->|Write SQL| Postgres[(PostgreSQL DB)]
        Handler -->|Publish Event| KafkaProducer[Kafka Producer]
    end

    KafkaProducer -->|Publish order - events| Kafka[Apache Kafka Broker]
    Kafka -->|Consume| NotificationService[Notification Service]

    subgraph NotificationService [Notification Service]
        Consumer[Kafka Consumer] -->|Structured Stdout Log| Promtail[Promtail Agent]
    end

    subgraph Observability Pipeline
        OrderService -.->|OTLP Traces/Metrics| OTEL[OTEL Collector]
        NotificationService -.->|OTLP Traces/Metrics| OTEL
        OTEL -.->|Push Traces| Tempo[Tempo Trace Storage]
        OTEL -.->|Push Metrics| Prometheus[Prometheus TSDB]
        Promtail -.->|Scrape & Push Logs| Loki[Loki Log Storage]
        Loki -.->|Read| Grafana[Grafana Dashboard]
        Tempo -.->|Read| Grafana
        Prometheus -.->|Read| Grafana
    end

    subgraph Security
        Vault[(HashiCorp Vault)] -.->|Provide Credentials| OrderService
        Vault -.->|Provide Credentials| NotificationService
    end
```

---

## 🛠️ Tech Stack & Design Decisions

| Component / Layer     | Technology                                                                                                 | Storage Pattern             | Core Role in Production                                                                                                                   |
|:----------------------|:-----------------------------------------------------------------------------------------------------------|:----------------------------|:------------------------------------------------------------------------------------------------------------------------------------------|
| **API Gateway**       | [KrakenD](file:///Users/huy/Desktop/huy/go-micro-stack/config/krakend/krakend.json)                        | Stateless                   | Transparent, high-performance router. Configured to preserve incoming trace headers and custom headers (`X-Idempotency-Key`).             |
| **Microservice A**    | [Order Service](file:///Users/huy/Desktop/huy/go-micro-stack/services/order-service/handler/order.go)      | Persistent (Postgres/Redis) | Receives order creation REST queries, checks Redis for idempotency lock, writes transaction to DB, and publishes to Kafka.                |
| **Microservice B**    | [Notification Service](file:///Users/huy/Desktop/huy/go-micro-stack/services/notification-service/main.go) | Stateless                   | Consumes Kafka events asynchronously, extracts the trace context, and logs shipping notifications.                                        |
| **Message Broker**    | Apache Kafka                                                                                               | Persistent Disk Volume      | Event log broker. Kafka topics, offsets, and partition states are persisted on disk via container named volumes.                          |
| **Relational DB**     | PostgreSQL                                                                                                 | Persistent Disk Volume      | Stores transactional order records. Migrated automatically at Order Service startup.                                                      |
| **Idempotency Cache** | Redis                                                                                                      | Persistent Disk Volume      | Enforces strict API idempotency checks using memory-backed caching mapped to disk persistence.                                            |
| **Secrets Manager**   | HashiCorp Vault                                                                                            | Persistent Raft Storage     | Secure key store. Configured with a Raft consensus storage system on disk rather than volatile in-memory storage.                         |
| **Collector Agent**   | [OTEL Collector](file:///Users/huy/Desktop/huy/go-micro-stack/config/otel/otel-collector.yaml)             | Stateless                   | Collects, batches, and exports traces to Tempo and metrics to Prometheus. Accesses Docker socket to gather container CPU/RAM utilization. |
| **Metric Storage**    | Prometheus                                                                                                 | Persistent Disk Volume      | Scrapes OTEL Collector metrics endpoint on disk storage.                                                                                  |
| **Log Storage**       | Loki                                                                                                       | MinIO Object Storage (S3)   | Stores index files and chunks of application container logs parsed by Promtail.                                                           |
| **Trace Storage**     | Tempo                                                                                                      | MinIO Object Storage (S3)   | Stores distributed trace block parquet files.                                                                                             |
| **Visualization**     | Grafana                                                                                                    | Persistent Disk Volume      | Visualizes Loki logs, Tempo traces, and Prometheus metrics on unified dashboards.                                                         |

---

## 📁 Repository Structure

```text
├── config/
│   ├── grafana/             # Datasources and local dashboard definitions
│   ├── krakend/             # KrakenD proxy and header configurations
│   ├── loki/                # Loki retention and S3 block storage mapping
│   ├── otel/                # OpenTelemetry Collector pipelines & docker_stats
│   ├── prometheus/          # Prometheus scraping intervals & targets
│   ├── promtail/            # Container log tailing regex parsers
│   └── tempo/               # Tempo trace parameters & S3 block storage mapping
├── scripts/
│   └── vault-init.sh        # Automates Vault raft init, unsealing, and token write
├── services/
│   ├── notification-service/# Consumer Go service subscribing to order events
│   ├── order-service/       # REST API Go service managing Postgres and Redis cache
│   └── shared/              # Common library code for Vault, Kafka headers, and OTEL
├── docker-compose.yml       # Production-ready persistent container orchestra
└── Makefile                 # Developer quickstart and execution commands
```

---

## 🛡️ Resiliency & Security Features

This architecture implements critical production-grade patterns:

1. **Zero Memory-Only Storage (Data Safety):**
    * Vault unseals and writes states to disk via **Raft consensus** (`vault_data`).
    * Loki and Tempo persist their log indexes and parquet trace blocks into **MinIO S3 object storage** (`minio_data`).
    * PostgreSQL (`postgres_data`), Redis (`redis_data`), Kafka (`kafka_data`), and Prometheus (`prometheus_data`) use
      persistent volumes.
2. **Context-Preserving Distributed Tracing:**
    * Uses a
      custom [KafkaHeaderCarrier](file:///Users/huy/Desktop/huy/go-micro-stack/services/shared/kafka/kafka.go#L14)
      implementing OpenTelemetry context propagation.
    * Trace spans flow continuously: `Client` $\rightarrow$ `KrakenD` $\rightarrow$ `Order Service` $\rightarrow$
      `Kafka headers` $\rightarrow$ `Notification Service`, creating a unified trace timeline.
3. **Idempotency Locking:**
    * REST requests are verified against unique idempotency keys stored in Redis.
    * Duplicate requests return cached JSON responses instantly, preventing double database writes or duplicate Kafka
      event publication.
4. **Least-Privilege Vault Integration:**
    * Go microservices use a restricted read-only token unsealed at startup. Services fetch connection strings
      dynamically, preventing credential leaks in env variables.

---

## ⚡ Quickstart (A to Z Local Testing)

To spin up the stack, unseal the vault, and trigger test transactions:

### Step 1: Start the Infrastructure

```bash
# Tear down any previous container instances
make docker-down

# Build and start all storage, security, and microservice containers
make docker-up
```

### Step 2: Unseal and Initialize Vault

```bash
# Initialize and unseal vault, provision secrets, write token
make vault-init

# Start/restart microservices to fetch unsealed vault secrets
docker-compose start order-service notification-service
```

### Step 3: Trigger Transactions

```bash
# Place a standard order through the API Gateway (port 8000)
make test-order

# Dispatch identical sequential requests to test idempotency caching
make test-idempotency
```

---

## 📊 Telemetry & Observability Guide

### 1. View CPU & RAM Gauges (Speedometers)

We have pre-provisioned a dashboard that includes CPU & Memory Gauge panels and Trend charts for both services.

1. Open **Grafana** at **`http://localhost:3000`** (login: `admin` / `admin`).
2. Go to **Dashboards** $\rightarrow$ **Browse**.
3. Open the **`Local Services`** folder.
4. Select the **`Local Services Resource Monitor`** dashboard to view the Gauges and time-series trends in real time.

![Grafana Resource Monitor Dashboard](assets/grafana_dashboard.jpg)

### 2. Trace Distributed Requests (Log to Trace)

1. Go to Grafana **Explore** and select **Loki** from the datasource dropdown.
2. Query `{container="notification-service"}` to view the notification logs.
3. Expand any log line. Under the fields, look for **TraceID** and click the blue **Tempo** button next to it.
4. Grafana will open a split-pane window showing the complete trace spans (Order handler $\rightarrow$ Kafka
   publishing $\rightarrow$ Notification consume).

![Grafana Distributed Tracing (Loki & Tempo)](assets/grafana_tracing.jpg)

### 3. Verify Scrape Targets

1. Open **Prometheus** at **`http://localhost:9090`**.
2. Go to **Status** $\rightarrow$ **Targets** to confirm that the `otel-collector` target is **`UP`**.
