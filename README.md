# Watcher AIOps Observability Pipeline

This project implements a high-performance, real-time Predictive AIOps Observability Agent. It ingests container metrics streams from an OpenTelemetry (OTel) Collector, persists them to an optimized SQLite database, and runs real-time analytical math engines to predict Out-of-Memory (OOM) crashes and detect performance anomalies.

---

## 1. Core Architecture Overview

The pipeline consists of the following components:
1.  **OpenTelemetry Collector**: Scrapes docker socket stats every 2 seconds, batches them, and pushes metrics to the Watcher Agent via HTTP POST.
2.  **FastAPI Metric Receiver**: Parses raw OTel JSON payloads, drops collector metrics, calculates CPU delta utilization, and runs the analytics loop.
3.  **In-Memory Sliding Buffers**: Stores a rolling 60-second sliding queue (using Python's `collections.deque(maxlen=60)`) of metrics for real-time trend analysis.
4.  **Uvicorn & WebSockets**: Broadcasts updates instantly to the HTML/CSS dark-mode dashboard.
5.  **SQLite Persistence Layer**: Persists metrics and logs alert transitions with standard deviation indexes.

### Data Flow Diagram
```
                  ┌─────────────────────────────────────┐
                  │        Docker Daemon Socket         │
                  └──────────────────┬──────────────────┘
                                     │ (Scrapes stats every 2s)
                                     ▼
                  ┌─────────────────────────────────────┐
                  │       OpenTelemetry Collector       │
                  └──────────────────┬──────────────────┘
                                     │ (Batches & POSTs JSON)
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│                        FastAPI RECEIVER AGENT                          │
│                                                                        │
│  1. Ingestion Endpoint (/v1/metrics)                                   │
│  2. Exclude OTel Collector Telemetry (Self-Filtering)                  │
│  3. Calculate Delta CPU Utilization (Scaling Raw CPU Counters)          │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
                   ┌───────────────────────────────────┐
                   │    Bulk SQLite Ingestion Batch    │
                   │ (Write to container_telemetry DB) │
                   └─────────────────┬─────────────────┘
                                     │
             ┌───────────────────────┴───────────────────────┐
             │ [Evaluate Metrics & Route to Engine Paths]     │
             └───────┬───────────────────────────────┬───────┘
                     │                               │
       (Memory Metrics)                    (Volatile Metrics)
             ▼                               ▼
┌───────────────────────────────┐   ┌────────────────────────────────┐
│   ENGINE A: OOM FORECASTER    │   │  ENGINE B: VOLATILITY DETECTOR │
│                               │   │                                │
│ 1. Double Holt's Smoothing    │   │ 1. Query Time-of-Day Context   │
│ 2. Monotonicity Trend Clamp   │   │    from SQLite (last 2 hours)  │
│    (T-4 raw check)            │   │ 2. Apply Volatility Noise Floor│
│ 3. Compute Time-to-Failure    │   │    (100KB/s net, 5% CPU floor) │
│    using level & trend speed  │   │ 3. Compute Insulated Z-Score   │
│ 4. Evaluate Threshold Gates   │   │    (Positive surges only)      │
└────────────┬──────────────────┘   └───────────────┬────────────────┘
             │                                      │
             └───────────────────┬──────────────────┘
                                 │ (Passes Anomaly Flag: True/False)
                                 ▼
┌────────────────────────────────────────────────────────────────────────┐
│                      ENGINE C: GOVERNOR VALIDATION                     │
│                                                                        │
│ 1. Proximity-Based Adaptive Debouncer (Dynamic Required Ticks):        │
│    - Memory >= 90% Limit -> 1 Tick | CPU >= 85% -> 3 Ticks             │
│ 2. Step-Function Plateau Suppressor:                                   │
│    - If memory trend decelerates (T_t < T_prev), trap in PENDING_DECAY │
│ 3. Flicker-Free State Transition Manager:                              │
│    - HEALTHY -> PENDING_ANOMALY -> CRITICAL_ALERT                      │
└────────────────────────────────────┬───────────────────────────────────┘
                                     │
                                     ▼
┌────────────────────────────────────────────────────────────────────────┐
│                        CACHE, BROADCAST & AUDIT                        │
│                                                                        │
│ 1. Save to in-memory Cache                                             │
│ 2. Broadcast via WebSockets -> Dashboard UI                            │
│ 3. If state transitions (CRITICAL_ALERT or RECOVERED):                 │
│    - Log natural language incident report in SQLite anomaly_alerts DB   │
│ 4. Run SQLite 2-Day TTL Pruning                                        │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Telemetry Preprocessing (CPU Delta calculation)

The OTel Collector sends raw cumulative CPU counters for the container (`usermode` and `kernelmode` in nanoseconds) and system CPU time. The Watcher Agent calculates true CPU utilization percent locally by computing the delta change between consecutive scrapes:

*   **Delta CPU**: `delta_cpu = (current_usermode + current_kernelmode) - (previous_usermode + previous_kernelmode)`
*   **Delta System**: `delta_system = current_system - previous_system`
*   **CPU Utilization**: `utilization = (delta_cpu / delta_system) * number_of_cores * 100.0`
*   **Idle Threshold**: If the total `delta_cpu` is less than or equal to 1,000,000 nanoseconds (1 millisecond), it is forced to `0.0%` to filter out background operating system noise.

---

## 3. Engine A: Holt's Linear Memory Forecaster (OOM Predictor)

Engine A monitors memory metrics (`container.memory.usage.total`, `container.memory.percent`, `container.memory.file`) to predict if a container is leaking memory and when it will crash.

### Step 1: Holt's Double Exponential Smoothing
The raw memory metrics are smoothed using Holt's linear trend algorithm (with smoothing parameters alpha = 0.5, beta = 0.5) to separate the baseline level from the trend speed:

*   **smoothed_level = alpha * current_value + (1.0 - alpha) * (previous_level + previous_trend)**
*   **smoothed_trend = beta * (smoothed_level - previous_level) + (1.0 - beta) * previous_trend**

### Step 2: Monotonicity Clamping Filter (Gap 2 Loophole Resolution)
If a memory leak decelerates slightly, Holt's math can overshoot and calculate a temporary negative trend (downward slope), which would falsely clear a critical alert even while usage remains high.
*   **The Guard**: The code checks the current memory value against the value from 4 seconds ago in history (`raw_t_minus_4`). 
*   If `current_value >= raw_t_minus_4` (usage is non-decreasing) but the calculated trend speed is negative, the engine overrides the trend and clamps it to a minimum growth speed of **`0.01 bytes/sec`**. This prevents false negatives and keeps the OOM countdown timer alive.

### Step 3: Time-to-Failure (TTF) Projection
To predict how soon the container will crash due to an OOM event, the engine projects the smoothed level (`L_t`) and smoothed trend growth rate (`T_t`) to estimate when it will breach the memory ceiling limit:
*   **Time-to-Failure Calculation**:
    `Seconds to Crash (ttf) = (Memory Limit - L_t) / T_t`
*   If the growth trend speed `T_t <= 0`, the memory usage is stable or shrinking, so the `ttf` is set to Infinity (no threat).
*   If `ttf <= 900 seconds (15 minutes)`, it indicates that the container is projected to run out of memory within 15 minutes, and the metric is immediately flagged as anomalous.

---

## 4. Engine B: Context-Insulated Volatility Detector

Engine B monitors fluctuating wave metrics (`container.cpu.utilization`, network bytes/drops, block I/O) to detect anomalous spikes.

### Step 1: Localized Time-of-Day Context Matrix
Instead of using a short-term 60-second window that can adapt to a bad state, Engine B compares current metrics to long-term historical baselines.
*   **Slotting**: Maps the current time into one of 48 half-hour slots per day (e.g. 14:00 to 14:30 is Slot 28).
*   **Historical Query**: Queries the SQLite database for records of the same metric for the same container between **2 hours ago** and **60 seconds ago** (excluding the current minute to prevent alert self-poisoning).
*   **Baseline Calculations**: Computes the historical mean (`mu_long`) and standard deviation (`sigma_long`) from those records. If there are fewer than 10 records, it defaults to safe baseline values (e.g., 20% CPU mean, 10% standard deviation).

### Step 2: Standard Deviation Volatility Noise Floors
To prevent false alarms during idle/low-traffic periods where standard deviation drops close to zero, the engine enforces minimum noise floors on `sigma_long`:
*   `container.network.io.usage.rx_bytes` / `tx_bytes`: Capped at a minimum of **100,000 bytes/s (100 KB/s)**.
*   `container.cpu.utilization`: Capped at a minimum of **5.0%**.
*   Network dropped packets: Capped at a minimum of **5 packets**.

### Step 3: Insulated Z-Score & Anomaly Criteria
*   **Z-Score Formula**: `z_score_val = (current_value - mu_long) / (sigma_long + 0.0001)`
*   **Absolute Saturation Floor**: If CPU utilization is 85% or higher, or network capacity utilization is 90% or higher, it is immediately flagged as anomalous regardless of Z-score.
*   **Positive Surge Filter**: Since we only care about resource surges, a metric is flagged anomalous if:
    `is_anomalous = (z_score_val > 3.0) or absolute_breached`
    *(This prevents negative Z-scores, like a drop in traffic when a container goes idle, from triggering false alarms).*

---

## 5. Engine C: Multi-Layered Governor Logic (Validation Gates)

Engine C evaluates the anomaly flags from Engines A and B to manage alert promotions and prevent flickers.

### Layer A: Proximity-Based Adaptive Debouncing
Determines how many consecutive seconds (`required_ticks`) a metric must remain anomalous before an alert transitions from warning to critical state:
*   **Memory**: If usage is 90% or higher of the limit, `required_ticks = 1` (instant critical alert). Otherwise, `required_ticks = 3`.
*   **CPU**: If CPU utilization is 85% or higher, `required_ticks = 3` (quick critical escalation). Otherwise, `required_ticks = 10` (debounds slow creep).
*   **Network Bytes**: If capacity utilization is 90% or higher, `required_ticks = 2`. Otherwise, `required_ticks = 3`.

### Layer B: Step-Plateau Suppressor (Gap 1 Loophole Resolution)
When a container initializes a transaction cache or loads an in-memory database, memory usage jumps instantly and then levels off. Holt's linear trend overshoots, creating a steep slope projection that predicts an OOM crash in seconds, triggering false alerts.
*   **The Guard**: If a memory metric is flagged as anomalous, the engine checks:
    `if current_trend < previous_trend and smoothed_level < 90% limit`
*   If this is true, the memory is decelerating and leveling off. The engine overrides the status to **`PENDING_DECAY`** and suspends the consecutive tick counter, trapping the false alarm in a safe, non-alerting hold state.

### Layer C: State Promotion & Flicker Control
Alert state transitions follow a strict ladder:
*   `HEALTHY` -> `PENDING_ANOMALY` -> `CRITICAL_ALERT` (when anomalous ticks count >= required_ticks).
*   If the anomaly condition fails for a single second, the consecutive counter resets to `0` and the status returns to `HEALTHY` immediately (no alert lag or screen flicker).

---

## 6. SQLite Persistence Layer

The local database `watcher_observability.db` provides recovery across agent restarts.

*   **Write-Ahead Logging (WAL) Mode**: Keeps database reads and writes concurrent.
*   **PRAGMA synchronous=NORMAL**: Writes are buffered in memory and flushed to disk in the background, keeping FastAPI requests non-blocking.
*   **Index Optimization**: A composite index is defined on `(container, metric, timestamp)` so database queries on startup return in less than 1 millisecond.
*   **2-Day TTL (Time-To-Live)**: A background query automatically prunes raw telemetry points older than **48 hours (172,800 seconds)** to cap disk utilization.
*   **Incident Logging**: The `anomaly_alerts` table only records two events to avoid log clutter:
    1.  When a metric transitions to `CRITICAL_ALERT` (Incident started).
    2.  When that metric returns to healthy, logged as `RECOVERED` (Incident resolved).

---

## 7. Natural Language Alerts Layer

Telemetry anomalies are translated into plain, human-readable sentences for the dashboard UI alert log:
*   **OOM Alert**: `Critical Alert: The service "k6-runner" is leaking memory and projected to crash in 12 minutes and 42 seconds!`
*   **CPU Surge**: `Critical Alert: The service "postgres" is experiencing an extreme, sustained surge in its CPU workload.`
*   **Incident Recovery**: `Recovered: The service "postgres" has returned to normal operations. The critical alert on its CPU workload has been cleared.`
