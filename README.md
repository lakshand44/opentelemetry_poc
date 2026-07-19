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
             │                               │
             ▼                               ▼
┌───────────────────────────────┐   ┌────────────────────────────────┐
│   ENGINE A: OOM FORECASTER    │   │  ENGINE B: VOLATILITY DETECTOR │
│                               │   │                                │
│ 1. Double Holt's Smoothing    │   │ 1. Query Time-of-Day Context   │
│ 2. Monotonicity Window Clamp  │   │    from SQLite (last 7 days'   │
│    (Window=3, Offset=4, non-  │   │    matching UTC slot, isolated │
│     overlapping)              │   │    by run_id, anomalous=0)     │
│ 3. 2-Tick Sharp-Drop Reset    │   │ 2. Apply Volatility Noise Floor│
│    with synthetic seeding     │   │    (100KB/s net, 5% CPU floor, │
│ 4. Compute Time-to-Failure    │   │    5 packets dropped floor)    │
│    using level & trend speed  │   │ 3. Compute Insulated Z-Score   │
│ 5. Evaluate Threshold Gates   │   │    (Positive surges only)      │
└────────────┬──────────────────┘   └───────────────┬────────────────┘
             │                                      │
             └───────────────────┬──────────────────┘
                                 │ (Passes Anomaly Flag: True/False)
                                 ▼
┌────────────────────────────────────────────────────────────────────────┐
│                      ENGINE C: GOVERNOR VALIDATION                     │
│                                                                        │
│ 1. Proximity-Based Adaptive Debouncer (Dynamic Required Ticks):        │
│    - Memory >= 90% Limit -> 1 Tick | Net >= 90% -> 2 Ticks             │
│    - CPU: Z-Score > 5.0 for 2 consecutive ticks -> 3 Ticks, else 10    │
│ 2. Step-Function Plateau Suppressor:                                   │
│    - If memory trend decelerates (T_t < T_prev), Traps in PENDING_DECAY│
│    - Requires flatness and limit ceiling checks; 15-tick Timeout       │
│ 3. Flicker-Free State Transition Manager & Hysteresis Lock-in:         │
│    - HEALTHY -> PENDING_ANOMALY -> CRITICAL_ALERT                      │
│    - Locked in CRITICAL_ALERT as long as anomaly stays True            │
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

### Step 2: Monotonicity Clamping Filter
If a memory leak decelerates slightly, Holt's math can overshoot and calculate a temporary negative trend (downward slope), which would falsely clear a critical alert even while usage remains high.
*   **Rolling Window Check**: The code calculates the rolling average of the last 3 samples (`avg_now`) and compares it against the rolling average from a non-overlapping lookback offset window of 3 samples (`avg_prev`, offset=4).
*   **The Guard**: If `avg_now >= avg_prev` (usage is non-decreasing over window averages) but the calculated trend speed is negative, the engine overrides the trend and clamps it to a minimum growth speed of **`MONOTONICITY_CLAMP_FRACTION * limit`** ($10^{-6}$ fractional limit). This prevents false negatives and keeps the OOM countdown timer alive.

### Step 3: Sharp-Drop Reset & Non-Destructive Seeding
To handle sudden garbage collection (GC) drops without locking in a permanent false positive negative trend (which disables leak predictions):
*   **Drop Confirmation**: If a 2-tick drop $\ge 5\%$ of the limit is confirmed (evaluating $Y_{t-2} - Y_{t-1} \ge 0.05 \times limit$ and $Y_{t-2} - Y_t \ge 0.05 \times limit$), the Holt level and trend are reset to the post-drop values.
*   **Synthetic Seeding**: A counter `ticks_since_drop` is set to `0`. For the next 7 ticks, all lookups in the history buffer that reference pre-drop timestamps are substituted with a fixed `reset_anchor_val` (the post-drop level). This prevents pre-drop peak metrics from contaminating window comparisons without mutating the actual telemetry history.

### Step 4: Time-to-Failure (TTF) Projection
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
*   **Slotting**: Maps the current time into one of 48 half-hour slots per day using `datetime.timezone.utc`.
*   **Historical Query**: Queries the SQLite database for records of the same UTC slot over the previous 7 days.
*   **Session Isolation**: Every query is filtered by `run_id = :current_run_id` to prevent restarted or redeployed container sessions from inheriting old version baseline anomalies.
*   **Past Anomaly Exclusion**: Filters baseline queries to strictly include `is_anomalous = 0` data. This prevents past incidents from self-poisoning standard deviations and falsely clearing ongoing alerts.
*   **Cold-start Fallback**: If history has fewer than `MIN_TOD_SAMPLES = 100` records, safe baseline placeholders are engaged (CPU: $\mu=20\%/\sigma=10\%$, Dropped: $\mu=0/\sigma=1$, Network Bytes: $\mu=100K/\sigma=50K$).

### Step 2: Standard Deviation Volatility Noise Floors
To prevent false alarms during idle/low-traffic periods where standard deviation drops close to zero, the engine enforces minimum noise floors on `sigma_long` plus a division epsilon floor:
*   `container.network.io.usage.rx_bytes` / `tx_bytes`: Capped at a minimum of **100,000 bytes/s (100 KB/s)**.
*   `container.cpu.utilization`: Capped at a minimum of **5.0%**.
*   Network dropped packets: Capped at a minimum of **5 packets**.
*   **Division Epsilon Floor**: All Z-score calculations enforce a `+0.0001` divisor offset to prevent division-by-zero math errors.

### Step 3: Insulated Z-Score & Anomaly Criteria
*   **Z-Score Formula**: `z_score_val = (current_value - mu_long) / (sigma_long + 0.0001)`
*   **Absolute Saturation Floor**: If CPU utilization is 85% or higher, or network capacity utilization is 90% or higher (against a 100 MB/s limit), it is immediately flagged as anomalous regardless of Z-score.
*   **Positive Surge Filter**: Since we only care about resource surges, negative Z-scores evaluate as healthy. A metric is flagged anomalous if:
    `is_anomalous = (z_score_val > 3.0) or absolute_breached`

---

## 5. Engine C: Multi-Layered Governor Logic (Validation Gates)

Engine C evaluates the anomaly flags from Engines A and B to manage alert promotions and prevent flickers.

### Layer A: Proximity-Based Adaptive Debouncing
Determines how many consecutive seconds (`required_ticks`) a metric must remain anomalous before an alert transitions from warning to critical state:
*   **Memory**: If usage is 90% or higher of the limit, `required_ticks = 1` (instant critical alert). Otherwise, `required_ticks = 3`.
*   **Network Bytes**: If capacity utilization is 90% or higher, `required_ticks = 2`. Otherwise, `required_ticks = 3`.
*   **CPU (2-Tick Extreme confirmation Gate)**: The required ticks scale to `required_ticks = 3` only if the CPU utilization is $\ge 85\%$ or the Z-score is extreme ($Z > 5.0$) for **2 consecutive ticks** (using `extreme_ticks_counters`). Otherwise, fallback CPU debouncing requires `10` ticks to prevent single noise spikes from triggering false alarms.

### Layer B: Step-Plateau Suppressor (Flatness Window Check)
When a container initializes a transaction cache or loads an in-memory database, memory usage jumps instantly and then levels off. Holt's linear trend overshoots, creating a steep slope projection that predicts an OOM crash in seconds, triggering false alerts.
*   **The Guard**: If a memory metric is flagged as anomalous, the engine checks four conditions:
    1.  **Deceleration Check:** Is the current trend less than the previous trend ($T_t < T_{prev}$)?
    2.  **Noise-Insulated Local Range Check:** Is the maximum difference in the last 3 samples within a threshold (`PLATEAU_NOISE_THRESHOLD_FRACTION = 0.001` or 0.1% of the limit)? This verifies the raw telemetry is flat.
    3.  **Ceiling Limit:** Is the smoothed level below the suppression max level ceiling (`PLATEAU_SUPPRESSION_MAX_LEVEL = 0.90` or 90% of the limit)?
    4.  **Timeout Guard:** Has the duration spent in this state not exceeded `PENDING_DECAY_TIMEOUT_TICKS = 15` ticks (30 seconds)?
*   If all these conditions are met, the engine overrides the status to **`PENDING_DECAY`** and suspends the consecutive tick counter, trapping the false alarm in a safe, non-alerting hold state. If a real leak resumes or the timeout expires, the suppression is released.

### Layer C: State Promotion & Flicker Control
Alert state transitions follow a strict ladder:
*   `HEALTHY` -> `PENDING_ANOMALY` -> `CRITICAL_ALERT` (when anomalous ticks count >= required_ticks).
*   **Hysteresis Lock-in**: Once a metric reaches `CRITICAL_ALERT`, it remains locked in the critical alert state as long as `is_anomalous` evaluates to True. It only resets to `HEALTHY` when `is_anomalous` becomes False. This prevents borderline metrics from flickering in and out of alert logs.
*   If the anomaly condition fails, the alert counter is reset to `0` and the status returns to `HEALTHY`. Project memory/OOM predictions are evicted.

---

## 6. SQLite Persistence Layer

The local database `watcher_observability.db` provides recovery across agent restarts.

*   **Write-Ahead Logging (WAL) Mode**: Keeps database reads and writes concurrent.
*   **PRAGMA synchronous=NORMAL**: Writes are buffered in memory and flushed to disk in the background, keeping FastAPI requests non-blocking.
*   **Database Schema Updates**: Telemetry rows are tagged with two new columns: `run_id` (the ephemeral container instance ID) and `is_anomalous` (0 or 1 metric evaluation flag).
*   **Index Optimization**: Composite indexes are defined on `(container, metric, run_id)` and `(container, metric, is_anomalous)` to ensure context matrix Time-of-Day baseline queries return in less than 1 millisecond.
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

---

## 8. Known Limitations

This section documents architectural boundaries and trade-offs of the predictive mathematical models:

### A. Telemetry Gap Sensitivity (Non-Uniform Scraping)
*   **Limitation:** Holt's double exponential smoothing and sliding lookback windows assume a constant tick spacing ($\Delta t \approx 2$ seconds). If telemetry collection is delayed or drops (due to network partitions or agent restarts), a large jump in values across the gap is processed as a single-tick step-change. This causes mathematical trend ($T_t$) spike overshoots. Standardizing the Holt equations for dynamic $\Delta t$ scaling is deferred to future releases.

### B. Cyclic Drop Stabilization (Periodic Workloads)
*   **Limitation:** If a container has highly cyclic or seasonal workloads (e.g., periodic cache flushes or database compactions crossing $\ge 5\%$ of the limit), the sharp-drop confirmation logic will repeatedly trigger a trend reset. This frequent resetting will prevent Holt's double smoothing from establishing a stable, long-term trend, which may disable or delay TTF calculations.

### C. Positive-Surge-Only Scope (Engine B)
*   **Limitation:** Engine B focuses on resource surges and over-utilization anomalies. Consequently, negative Z-scores (e.g., CPU/network dropping to 0% due to a crash or service hang) are treated as healthy. Detecting service crashes/hangs requires separate, low-utilization threshold checks.

### D. Weekday/Weekend Baseline Blending (Engine B)
*   **Limitation:** Engine B's context matrix queries matching time-of-day slots from the previous 7 days indiscriminately, blending weekday and weekend workload characteristics. For services with highly distinct weekend/weekday utilization profiles, this can result in inflated standard deviations ($\sigma_{long}$) or shifted means ($\mu_{long}$), reducing Z-score sensitivity. Standardizing the baselines to separate weekdays from weekends is deferred.

### E. Noise-Floor Sensitivity Tradeoff (Engine B)
*   **Limitation:** Containers with very low idle baselines (e.g., <1% CPU) have a raised effective detection floor (baseline + 3×noise-floor-$\sigma$) due to the fixed $\sigma \ge 5.0\%$ CPU noise floor. Consequently, real anomalies smaller than this floor may go undetected.

### F. Uncalibrated Tunable Constants (All Engines)
*   **Limitation:** All tunable constants (`MONOTONICITY_CLAMP_FRACTION`, `SHARP_DROP_THRESHOLD_FRACTION`, `PLATEAU_NOISE_THRESHOLD_FRACTION`, `PENDING_DECAY_TIMEOUT_TICKS`, `PLATEAU_SUPPRESSION_MAX_LEVEL`, `MIN_TOD_SAMPLES`, all noise floors, and `Z_SCORE_EXTREME_THRESHOLD`) are unvalidated placeholders pending calibration against real production incident data.
