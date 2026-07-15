# Watcher AIOps Observability Pipeline

This project is a real-time Predictive AIOps Observability Agent. It ingests container metrics streams from an OpenTelemetry (OTel) Collector, stores them in an optimized SQLite database, and runs real-time analytical math engines to predict Out-of-Memory (OOM) crashes and detect anomalies before they cause service downtime.

---

## Core System Architecture

1.  **OTel Collector**: Gathers container metrics (CPU, Memory, Network, Disk I/O) from the system's Docker daemon and exports them via HTTP POST packets every 2 seconds to the Watcher Agent.
2.  **FastAPI Receiver**: Parses incoming OpenTelemetry JSON payloads, excludes collector telemetry, computes delta CPU metrics, and triggers the mathematical analytics pipeline.
3.  **AIOps Engines**: Runs three real-time evaluation engines (Engine A, B, and C) to detect threat conditions and predict failures.
4.  **Uvicorn & WebSockets**: Broadcasts real-time container metrics and alert statuses instantly to the frontend.
5.  **SQLite Persistence Layer**: Writes raw telemetry and transition incident logs to a local database with a rolling retention policy.
6.  **HTML/CSS Dashboard**: Displays a premium dark-themed UI showing real-time statistics, leak rates, and natural language alerts.

---

## The Three Predictive AIOps Engines

Telemetry metrics are routed through three independent mathematical engines:

```
                  [ Incoming Metric ]
                           │
             ┌─────────────┴─────────────┐
             ▼                           ▼
      [ Engine A ]                [ Engine B ]
    (Memory Metrics)          (Volatile Metrics)
   Linear Regression           Z-Score Volatility
   Least-Squares Slope          Noise Floor Filter
             │                           │
             └─────────────┬─────────────┘
                           │ (Flagged Anomalous)
                           ▼
                    [ Engine C ]
                 (Validation Gate)
               3 Consecutive Seconds
                           │
                           ▼
                  [ State Elevated ]
             (PENDING -> CRITICAL Alert)
```

### 1. Engine A: Linear Intercept Forecaster (OOM Predictor)
Used for progressive resource consumption metrics:
*   `container.memory.usage.total`
*   `container.memory.percent`
*   `container.memory.file`

#### How the Math Works:
Engine A calculates a moving trend line of the last 60 seconds of data points using **Linear Least-Squares Regression**:
*   Equation: `y = m * x + b`
*   **Slope (m)**: Represents the speed of the memory leak in bytes per second. If the slope is negative or flat, the container is safe.
*   **Intercept (b)**: Represents the smoothed current memory usage.
*   **Time to Failure Prediction**: The engine finds the intersection point between the trend line and the container's hard memory limit:
    `Seconds to Crash = (Memory Limit - Intercept) / Slope`
*   If the time to crash is less than **15 minutes (900 seconds)**, the metric is flagged as anomalous.

---

### 2. Engine B: Stabilized Volatile Anomaly Detector
Used for rapidly fluctuating wave-like metrics:
*   `container.cpu.utilization`
*   `container.network.io.usage.rx_bytes` / `tx_bytes`
*   `container.network.io.usage.rx_dropped` / `tx_dropped`
*   `container.blockio.io_service_bytes_recursive`

#### How the Math Works:
Engine B calculates the volatility of the metric using **Z-Score analysis** over the last 60 seconds:
*   Equation: `Z-Score = (Current Value - Mean) / Standard Deviation`
*   **Standard Deviation**: Measures how much the metric fluctuates during normal behavior.
*   **Dynamic Noise Floors**: To prevent false alarms during idle periods when standard deviation drops near zero, the engine enforces baseline noise floors:
    *   CPU: minimum standard deviation of 5 percent.
    *   Network Bytes: minimum standard deviation of 100 KB/s.
    *   Packet Drops: minimum standard deviation of 5 packets.
*   If the calculated absolute Z-Score is greater than **3.0**, the metric is flagged as anomalous.

---

### 3. Engine C: Consecutive Validation Gate
To prevent temporary spikes (false positives) from triggering alerts, Engine C acts as a time-based validation gate:
*   **Tick 1**: First anomaly detected -> State set to `PENDING_ANOMALY`.
*   **Tick 2**: Second anomaly detected -> State remains `PENDING_ANOMALY`.
*   **Tick 3**: Third anomaly detected -> State elevated to `CRITICAL_ALERT`.
*   If the anomaly resolves at any point before Tick 3, the counter resets back to `0` and status returns to `HEALTHY`.

---

## SQLite Database Persistence Layer

The database (`watcher_observability.db`) ensures the application doesn't lose history or start with "cold" caches when restarted.

### 1. Optimization Settings
To support high-frequency writes without blocking the dashboard:
*   **Write-Ahead Logging (WAL) Mode**: Enables concurrent database reads and writes.
*   **Synchronous Normal**: Writes are buffered in memory and flushed to disk in the background, keeping the Python app responsive.

### 2. Table Schemas
The database schema consists of the following two tables:

#### Table A: `container_telemetry`
Stores raw performance metric data streams used for rehydrating moving average/regression window deques:
*   `id` (INTEGER, Primary Key, Auto-increment): Unique record ID.
*   `timestamp` (REAL): Unix epoch timestamp of metrics arrival.
*   `container` (TEXT): Name of the monitored container.
*   `metric` (TEXT): Telemetry metric name.
*   `value` (REAL): Recorded numeric value.
*   **B-Tree Search Index**: Created on `(container, metric, timestamp)` to speed up history queries to less than 1 millisecond.
*   **2-Day TTL**: A background query automatically deletes telemetry records older than 48 hours to cap disk space.

#### Table B: `anomaly_alerts`
A permanent audit log recording verified critical incidents and their subsequent recoveries:
*   `id` (INTEGER, Primary Key, Auto-increment): Unique alert event ID.
*   `timestamp` (REAL): Unix epoch timestamp when the state transition occurred.
*   `container` (TEXT): Name of the affected container.
*   `metric` (TEXT): The anomalous metric key.
*   `status` (TEXT): Severity status (either `CRITICAL_ALERT` or `RECOVERED`).
*   `z_score` (REAL, Nullable): Calculated volatility z-score (for CPU/Network).
*   `time_to_failure` (REAL, Nullable): Estimated seconds until OOM crash (for Memory).
*   `slope` (REAL, Nullable): Memory consumption growth speed (for Memory).
*   `message` (TEXT): Natural language alert explanation text.

---

### 3. Future Database Migration (PostgreSQL)
To scale this observability agent for high-density production environments with hundreds of containers, we will migrate the persistence layer from a local SQLite file to **PostgreSQL** (specifically **TimescaleDB** extension for time-series optimization). 

This migration will provide:
*   **Time-Series Hypertables**: Automatic partitioning of telemetry metrics by time for highly optimized disk writes.
*   **Distributed Architecture**: Separation of the FastAPI receiver from the database server to prevent local I/O resource contention.
*   **Enterprise Integration**: Out-of-the-box support for professional business intelligence tools (Grafana, Metabase) to query historical alerts directly.

---

### 4. Startup Cache Recovery (Rehydration)
When the Watcher Agent starts up, it queries `container_telemetry` for any metrics recorded in the last 60 seconds. It pre-populates the memory buffers so the analytical engines can calculate slopes and Z-scores immediately upon boot.

---

## Natural Language Alerts Layer
Technical values are translated before they are shown in the UI alert log:
*   *Memory Leak*: `Critical Alert: The service 'k6-runner' is leaking memory and projected to crash in 12 minutes and 42 seconds!`
*   *CPU Surge*: `Critical Alert: The service 'postgres' is experiencing an extreme, sustained surge in its CPU workload.`
*   *Incident End*: `Recovered: The service 'postgres' has returned to normal operations. The critical alert on its CPU workload has been cleared.`

---

## How to Run the Project

1.  **Start the Watcher Agent**:
    ```bash
    python watcher_agent.py
    ```
2.  **Start the OpenTelemetry Collector**:
    ```bash
    docker compose up
    ```
3.  **Open the Dashboard**:
    Navigate to `http://localhost:8000` in your web browser.
