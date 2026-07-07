# Microservices Testing & Tracing Guide

This guide provides step-by-step instructions to verify, inspect, and trace transactions in the microservices application locally from A to Z.

---

## 1. Prerequisites & Services Startup

First, ensure the entire environment is built, running, and Vault is provisioned:

```bash
# Tear down any previous container instances
make docker-down

# Build and start all storage, security, and microservice containers
make docker-up

# Initialize, unseal, and provision secrets in Vault
make vault-init
```

To confirm all containers are running and healthy:
```bash
docker ps
```
You should see `order-service`, `notification-service`, `krakend`, `postgres`, `redis`, `kafka`, `vault`, `minio`, `otel-collector`, `prometheus`, `loki`, `tempo`, `promtail`, and `grafana` listed as running.

---

## 2. Triggering Test Transactions

Use the automated Makefile test targets to submit orders:

### Test Case A: Place a New Order
Submit an order through the KrakenD API Gateway (port `8000`), which forwards it to the Order Service (port `8081`):
```bash
make test-order
```
* **Success Output:** `HTTP/1.1 201 Created` with a returned JSON payload containing a new order ID (e.g., `"id":"fffadafb-f985..."`).

### Test Case B: Test HTTP Idempotency Caching
Place two concurrent orders using the exact same `X-Idempotency-Key` header:
```bash
make test-idempotency
```
* **First request output:** Returns `HTTP/1.1 201 Created` containing a newly generated order.
* **Second request output:** Instantly returns the identical `HTTP/1.1 201 Created` cached body from Redis.

---

## 3. Inspecting the Storage & State

### Postgres (Relational DB)
Verify that orders and idempotency audit logs are written to Postgres:
```bash
# Query the orders table
docker exec -it postgres psql -U postgres -d orders -c "SELECT * FROM orders;"

# Query the idempotency keys audit table
docker exec -it postgres psql -U postgres -d orders -c "SELECT * FROM idempotency_keys;"
```

### Redis (Distributed Cache)
Check the idempotency key lock and response payloads cached in Redis:
```bash
# List idempotency keys
docker exec -it redis redis-cli KEYS "idempotency:*"

# Read the cached JSON payload of a completed transaction
docker exec -it redis redis-cli GET "idempotency:idemp-key-static-123"
```

### Kafka (Message Queue UI)
You can visually inspect Kafka topics, partitions, consumer group offsets, and messages:
1. Open your browser and navigate to **Kafka UI** at `http://localhost:8085`.
2. Click on **Topics** -> `order-events` -> **Messages** to view published JSON order events.
3. Click on **Consumer Groups** to check if `notification-group` is healthy and caught up with offsets.

---

## 4. End-to-End Tracing & Logging (Grafana)

OpenTelemetry trace spans are automatically propagated from:
`KrakenD Gateway` -> `Order Service REST Handler` -> `Kafka Message Headers` -> `Notification Service Subscriber`

Here is how to search, correlate, and visualize the full trace:

### Step A: Access Grafana
1. Open your browser and navigate to **Grafana** at `http://localhost:3000`.
2. Log in with the default credentials:
   * **Username:** `admin`
   * **Password:** `admin`

### Step B: Trace Hop via Loki Logs
1. Click the **Menu** (three lines on top-left) -> **Explore**.
2. Select **Loki** from the datasource dropdown menu at the top.
3. In the query builder, enter the following query to view Notification Service logs:
   ```text
   {container="notification-service"}
   ```
4. Click **Run Query**. You will see logs in the JSON format:
   ```json
   {"level":"info","logger":"notification-service","msg":"Notification dispatched for order...","trace_id":"e82e9b1c6aab7a9af5c0f1146fdd6d01",...}
   ```
5. Expand any log line. Under the fields, look for **TraceID**.
6. Because Grafana provisioning is linked, you will see a clickable **TraceID** link next to the value (e.g. `Tempo`).
7. Click the **TraceID (Tempo)** link. Grafana will open a split-pane window showing the Tempo trace!

### Step C: Inspecting the Span Timeline in Tempo
The Tempo trace visualization displays the distributed transaction timeline:
* **Span 1: `order-service` -> `CreateOrder`** (Handles incoming POST request, queries Redis, writes Postgres DB row).
* **Span 2: `order-service` -> `order-events publish`** (Serializes and writes event message to Kafka partition).
* **Span 3: `notification-service` -> `SendNotification`** (Kafka consumer reads partition header, extracts the OTEL trace context carrier, continues the trace, logs shipment JSON stdout, and completes).

---

## 5. OpenTelemetry Metrics & Prometheus

Metrics are collected and aggregated by the OTEL Collector and scraped by Prometheus.

### Scrape Targets Verification
To verify that Prometheus is successfully scraping the OTEL Collector metrics:
1. Open your browser and navigate to the Prometheus dashboard at **`http://localhost:9090`**.
2. Go to **Status** -> **Targets**.
3. Confirm that the `otel-collector` endpoint (`http://otel-collector:8889/metrics`) shows a state of **`UP`**.

### Querying Metrics
You can query metric values using PromQL directly in Prometheus or Grafana:
* **Prometheus UI:** Navigate to **`http://localhost:9090`**, enter `go_goroutines` or `go_memstats_alloc_bytes` in the search block, click **Execute**, and click the **Graph** tab to see metrics graphed.
* **Grafana Explore UI (Recommended):** Open Grafana at **`http://localhost:3000`** (admin/admin), click **Explore**, select **Prometheus** from the top-left dropdown, and type in a query like `go_goroutines` to visualize Go runtime execution statistics.

### Container Resource Utilization (CPU & RAM)
The OpenTelemetry Collector is configured to collect Docker daemon socket stats via the `docker_stats` receiver. This allows you to monitor RAM and CPU consumption per container directly.

In Grafana Explore (selecting **Prometheus** datasource) or the Prometheus UI:
* **RAM Usage (Bytes):** Query `otel_container_memory_usage_total_bytes`
  * Example to filter only Order Service:
    `otel_container_memory_usage_total_bytes{container_name="order-service"}`
  * Example to filter only Notification Service:
    `otel_container_memory_usage_total_bytes{container_name="notification-service"}`
* **CPU Utilization Ratio (1.0 = 100% of 1 CPU Core):** Query `otel_container_cpu_utilization_ratio`
  * Example:
    `otel_container_cpu_utilization_ratio{container_name="order-service"}`
* **RAM Usage Percentage:** Query `otel_container_memory_percent_ratio`

### Pre-provisioned Resource Monitor Dashboard
We have pre-provisioned a dashboard that includes CPU & Memory Gauge (speedometer) panels and Trend charts for both services. To access it:
1. Open Grafana at **`http://localhost:3000`** (admin/admin).
2. Go to **Dashboards** -> **Browse** (or click the search bar at the top).
3. Open the **`Local Services`** folder.
4. Select the **`Local Services Resource Monitor`** dashboard to view the Gauges and time-series trends!

---

## 6. Cleaning Up

To shut down and wipe local storage volumes (such as database files, Kafka brokers, and Loki logs) to start clean:
```bash
make docker-down
```

---

## Reference Code Files
* **Docker Setup:** [docker-compose.yml](file:///Users/huy/Desktop/huy/go-micro-stack/docker-compose.yml)
* **Automation Helper:** [Makefile](file:///Users/huy/Desktop/huy/go-micro-stack/Makefile)
* **Vault Initialization:** [scripts/vault-init.sh](file:///Users/huy/Desktop/huy/go-micro-stack/scripts/vault-init.sh)
* **API Gateway Configuration:** [config/krakend/krakend.json](file:///Users/huy/Desktop/huy/go-micro-stack/config/krakend/krakend.json)
