# Watcher Agent - Real-Time AIOps Observability Platform

An agentic, real-time AIOps telemetry ingestion and mathematical analysis platform. The system ingests streaming container metrics, dynamically registers infrastructure assets, tracks user configuration histories, performs double exponential forecasting, and provides manual anomaly resolution workflows.

---

## Key Features & Architecture

The application is structured across five major operational tabs:

1. **Asset Configuration & Severity Limits (Tab 1)**
   * **Dynamic Discovery:** Automatically registers server hosts, queues, databases, and microservices upon receiving their first metrics.
   * **Active Toggles:** Watch Asset toggle switches dynamically enable/disable monitoring streams.
   * **Per-Asset Thresholds:** Configure custom **P2** and **P3** alarm limits (from 50% to 90%) individually for each asset. Settings persist dynamically in the browser's `localStorage` and sync to the backend.

2. **Real-Time Threshold Breach Evaluator (Tab 2)**
   * Evaluates percentage-based metrics (CPU and memory utilization rates) in real time.
   * Compares values against the individual asset's custom configured limits:
     * **P0 (Outage):** >= 95%
     * **P1 (Critical):** >= 90%
     * **P2 (Major):** Custom (Default: 80%)
     * **P3 (Warning):** Custom (Default: 70%)
   * Displays status badge indicators (`🟢 Normal`, `🟡 Warning`, `🟠 Major`, `🔴 Critical`).

3. **Time Series Trend Engine (Tab 3)**
   * **Predictive Engine:** Employs Holt's Double Exponential Smoothing to detect memory leaks and forecast Time-To-Failure (TTF) crash countdowns.
   * **Anomaly Engine:** Runs Z-score analysis to identify CPU and network utilization rate spikes.
   * **Clean Details Drawers:** Conditionally hides details panels during nominal states and exposes them during anomalies. Metric names wrap cleanly to prevent layout clipping.

4. **Alerts & Predicted Anomalies (Tab 4)**
   * **Alert Persistence:** Telemetry alarms persist in the unified banner view until manually cleared.
   * **Resolve Action:** A manual "Resolve Anomaly" button updates the alert state in SQLite and records the action.
   * **Alert Context Info Modal:** Clicking any alert card presents a natural language summary of historical trends and recovery operations, alongside a recent database activity log.

5. **User Action Audit Logs (Tab 5)**
   * Tracks user interaction history with precise timestamps.
   * Logs events such as toggling watch status (`WATCH_TOGGLE`), updating per-asset threshold limits (`LIMIT_CHANGE`), and resolving anomalies (`ALERT_RESOLVE`).

---

## File Structure

```
roc_poc/
├── main.py                     # FastAPI application entrypoint & startup task loops
├── config.py                   # Classification limits, parameters, and metric nomenclature translation mappings
├── models.py                   # Shared data objects
├── mock_telemetry_generator.py # Telemetry generator simulating metric streams & memory leaks
├── watcher_agent_wireframe.html# Single-page wireframe dashboard UI
├── core/
│   ├── engines.py              # Analytical mathematical algorithms (Holt's, Z-score, classification)
│   ├── kafka_worker.py         # Metrics parser, translation, cache broadcast, & thread executor hooks
│   └── state.py                # Global runtime state caches (memory limit, counters, WebSocket connections)
├── routes/
│   ├── dashboard.py            # Rest API endpoints for UI caching, toggles, history, audit, and resolution
│   └── metrics.py              # HTTP post receiver endpoint for telemetry ingestion
└── services/
    └── db_service.py           # SQLite database persistence layer (telemetry, alerts, audit logs, discovered assets)
```

---

## Database Schemas

All states are persisted locally in `watcher_observability.db` containing four primary tables:

1. **`discovered_assets`**: Holds host names, type categories, active tracking status, and metrics.
2. **`container_telemetry`**: Stores raw historical telemetry values with indexing to support context baseline retrievals.
3. **`anomaly_alerts`**: Tracks alerts, anomaly types, severities, and the resolution state (`resolved = 0` or `1`).
4. **`user_audit_logs`**: Logs user changes, timestamps, and action descriptions.

---

## Startup Instructions

### Prerequisites
* Python 3.8+
* Active virtual environment (`.venv`) with dependencies installed from `requirements.txt`.

### Step 1: Run the Backend Server
Launch the FastAPI application:
```bash
python main.py
```
*The server will initialize the SQLite database, bind to port `8000`, and start the background metric ingestion loop.*

### Step 2: Run the Mock Telemetry Generator
Open a separate terminal window, activate the virtual environment, and run the simulator:
```bash
python mock_telemetry_generator.py
```
*This streams metrics (such as CPU rates, EBS write counts, and memory leaks) to the backend.*

### Step 3: Open the Dashboard UI
Open `watcher_agent_wireframe.html` directly in your web browser:
```bash
open watcher_agent_wireframe.html
```
*Toggle the active monitoring switch next to any asset to begin tracking metrics, alerts, and time series trend forecasts in real time.*
