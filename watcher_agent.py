import uvicorn
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect, UploadFile, File, Form
import datetime
from fastapi.responses import HTMLResponse
import gzip
import json
import time
import math
import asyncio
from collections import deque
from typing import List, Dict, Tuple
import sqlite3

app = FastAPI(title="Watcher Realtime AIOps Dashboard")

from fastapi.middleware.cors import CORSMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
    
    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
        
    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

manager = ConnectionManager()

# Global in-memory cache to store the latest values of each metric per container.
metrics_cache = {}

# Global container history mapping for raw CPU metrics.
# Layout: { container_id: (previous_cpu_total, previous_system_total) }
# We use the OTLP payload timeUnixNano (in nanoseconds) as the system total baseline.
container_history: Dict[str, Tuple[float, float]] = {}

# Map container_id to human-readable service/container name
container_names: Dict[str, str] = {}

# Rolling 60-second FIFO cache windows.
# Key: (container_name, metric_name) -> deque of (timestamp_seconds, raw_value)
metrics_history: Dict[Tuple[str, str], deque] = {}

# Dynamic memory limit tracking for OOM predictions.
# Key: container_name -> usage limit in bytes
memory_limits: Dict[str, float] = {}

# Consecutive warning alerts state trackers (Engine C)
# Key: (container_name, metric_name) -> consecutive warning count
alert_counters: Dict[Tuple[str, str], int] = {}
pending_decay_counters: Dict[Tuple[str, str], int] = {}
extreme_ticks_counters: Dict[Tuple[str, str], int] = {}

# Active alert status states
# Key: (container_name, metric_name) -> "HEALTHY" / "PENDING_ANOMALY" / "PENDING_DECAY" / "CRITICAL_ALERT"
alert_states: Dict[Tuple[str, str], str] = {}

# OOM impending warning states (Seconds to failure)
# Key: (container_name, metric_name) -> float (seconds to failure)
oom_predictions: Dict[Tuple[str, str], float] = {}

# Z-score tracking
# Key: (container_name, metric_name) -> float (z-score value)
z_scores_tracker: Dict[Tuple[str, str], float] = {}

# Memory leak slope rate tracking (Engine A)
# Key: (container_name, metric_name) -> float (slope per second)
memory_slopes_tracker: Dict[Tuple[str, str], float] = {}

# Holt's linear trend parameters tracking (Engine A)
# Key: (container_name, metric_name) -> {"level": float, "trend": float, "last_trend": float}
holt_states: Dict[Tuple[str, str], Dict[str, float]] = {}

# Network byte history tracking for rate calculation
# Key: (container_name, metric_name) -> (prev_bytes_val, prev_timestamp)
network_history: Dict[Tuple[str, str], Tuple[float, float]] = {}

# Localized Time-of-Day Context Matrix stub
# Key: (container_name, metric_name, slot_index) -> (mu_long, sigma_long)
TOD_CONTEXT_MATRIX: Dict[Tuple[str, str, int], Tuple[float, float]] = {}

def get_time_of_day_context(container: str, metric: str, current_time: float, run_id: str) -> Tuple[float, float]:
    # Calculate 30-minute localized historical time-of-day slot (0-47) in UTC timezone
    now_dt = datetime.datetime.fromtimestamp(current_time, datetime.timezone.utc)
    slot = (now_dt.hour * 60 + now_dt.minute) // 30
    
    matrix_key = (container, metric, slot)
    if matrix_key in TOD_CONTEXT_MATRIX:
        return TOD_CONTEXT_MATRIX[matrix_key]
        
    # Query matching slots from the previous 7 days in UTC
    today_midnight_ts = datetime.datetime(now_dt.year, now_dt.month, now_dt.day, tzinfo=datetime.timezone.utc).timestamp()
    slot_start = today_midnight_ts + slot * 1800
    slot_end = slot_start + 1800
    
    N_DAYS = 7
    one_day = 24 * 60 * 60
    range_queries = []
    params = [container, metric, run_id]
    
    for d in range(1, N_DAYS + 1):
        start_d = slot_start - d * one_day
        end_d = slot_end - d * one_day
        range_queries.append("(timestamp >= ? AND timestamp < ?)")
        params.extend([start_d, end_d])
        
    where_clause = " OR ".join(range_queries)
    
    try:
        conn = sqlite3.connect(DB_FILE)
        cursor = conn.cursor()
        cursor.execute(f"""
            SELECT value FROM container_telemetry
            WHERE container = ? AND metric = ? AND run_id = ? AND is_anomalous = 0 AND ({where_clause})
        """, params)
        rows = cursor.fetchall()
        conn.close()
    except Exception as e:
        print(f"Error querying telemetry baseline from DB: {str(e)}", flush=True)
        rows = []
        
    if len(rows) >= MIN_TOD_SAMPLES:
        values = [r[0] for r in rows]
        n = len(values)
        mu = sum(values) / n
        variance = sum((x - mu) ** 2 for x in values) / n
        sigma = math.sqrt(variance)
        return mu, sigma
    else:
        # Defaults if insufficient history (unvalidated placeholders, pending tuning)
        if "cpu.utilization" in metric:
            return 20.0, 10.0
        elif "dropped" in metric:
            return 0.0, 1.0
        elif "bytes" in metric:
            return 100000.0, 50000.0
        else:
            return 0.0, 1.0

# Engine A configuration tunables
HOLT_ALPHA = 0.5
HOLT_BETA = 0.5
MONOTONICITY_WINDOW_SIZE = 3      # N samples for rolling average
MONOTONICITY_LOOKBACK_OFFSET = 4  # Lookback offset (seconds/samples)
MONOTONICITY_CLAMP_FRACTION = 1e-6
SHARP_DROP_THRESHOLD_FRACTION = 0.05

# Engine C Tunable Plateau Suppressor Constants
# NOTE: These are unvalidated placeholders. Tuning should be adjusted
# based on production incident telemetry.
PLATEAU_NOISE_THRESHOLD_FRACTION = 0.001  # Max allowed range for flatness as fraction of Limit
PENDING_DECAY_TIMEOUT_TICKS = 15          # Max consecutive ticks allowed in PENDING_DECAY
PLATEAU_SUPPRESSION_MAX_LEVEL = 0.90      # Max Level fraction above which suppression is disabled

# Engine B Tunable Context Matrix Constants
# NOTE: These are unvalidated placeholders. Tuning should be adjusted
# based on production incident telemetry.
MIN_TOD_SAMPLES = 100                 # Min historical samples required for baseline
Z_SCORE_EXTREME_THRESHOLD = 5.0       # Z-score limit above which CPU debouncing scales to 3 ticks

def update_holt_trend(container: str, metric: str, value: float, timestamp: float, limit: float) -> Tuple[float, float]:
    key = (container, metric)
    
    is_sharp_drop = False
    if key in metrics_history and len(metrics_history[key]) >= 3:
        curr_val = metrics_history[key][0][1]
        prev_val = metrics_history[key][1][1]
        prev2_val = metrics_history[key][2][1]
        if prev2_val - prev_val >= SHARP_DROP_THRESHOLD_FRACTION * limit and prev2_val - curr_val >= SHARP_DROP_THRESHOLD_FRACTION * limit:
            is_sharp_drop = True
            
    if key not in holt_states or is_sharp_drop:
        holt_states[key] = {
            "level": value,
            "trend": MONOTONICITY_CLAMP_FRACTION * limit if is_sharp_drop else 0.0,
            "last_trend": 0.0,
            "ticks_since_drop": 0 if is_sharp_drop else 99,
            "reset_anchor_val": value if is_sharp_drop else None
        }
        return value, MONOTONICITY_CLAMP_FRACTION * limit if is_sharp_drop else 0.0
    
    state = holt_states[key]
    L_prev = state["level"]
    T_prev = state["trend"]
    ticks_since_drop = state.get("ticks_since_drop", 99)
    reset_anchor_val = state.get("reset_anchor_val")
    if reset_anchor_val is None:
        reset_anchor_val = value
    
    alpha = HOLT_ALPHA
    beta = HOLT_BETA
    L_t = alpha * value + (1.0 - alpha) * (L_prev + T_prev)
    T_t = beta * (L_t - L_prev) + (1.0 - beta) * T_prev
    
    # Monotonicity & Trend Sanity Filtering using windowed rolling averages
    N = MONOTONICITY_WINDOW_SIZE
    offset = MONOTONICITY_LOOKBACK_OFFSET
    
    # Ensure they do not overlap in time
    assert offset >= N, f"MONOTONICITY_LOOKBACK_OFFSET ({offset}) must be >= MONOTONICITY_WINDOW_SIZE ({N}) to prevent overlapping windows."
    
    # Seeding gate: replace pre-drop historical samples with the post-drop reset value
    if len(metrics_history[key]) >= offset + N:
        now_samples = []
        for i in range(N):
            if i >= ticks_since_drop:
                now_samples.append(reset_anchor_val)
            else:
                now_samples.append(metrics_history[key][i][1])
        avg_now = sum(now_samples) / N
        
        prev_samples = []
        for i in range(N):
            if (offset + i) >= ticks_since_drop:
                prev_samples.append(reset_anchor_val)
            else:
                prev_samples.append(metrics_history[key][offset + i][1])
        avg_prev = sum(prev_samples) / N
        
        if avg_now >= avg_prev and T_t < 0.0:
            T_t = MONOTONICITY_CLAMP_FRACTION * limit
            
    if ticks_since_drop < 7:
        state["ticks_since_drop"] = ticks_since_drop + 1
            
    state["level"] = L_t
    state["last_trend"] = T_prev
    state["trend"] = T_t
    return L_t, T_t

DB_FILE = "watcher_observability.db"

def init_db():
    conn = sqlite3.connect(DB_FILE)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS container_telemetry (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL,
            container TEXT,
            metric TEXT,
            value REAL,
            is_anomalous INTEGER DEFAULT 0,
            run_id TEXT
        );
    """)
    try:
        conn.execute("ALTER TABLE container_telemetry ADD COLUMN is_anomalous INTEGER DEFAULT 0;")
    except sqlite3.OperationalError:
        pass
    try:
        conn.execute("ALTER TABLE container_telemetry ADD COLUMN run_id TEXT;")
    except sqlite3.OperationalError:
        pass

    conn.execute("""
        CREATE TABLE IF NOT EXISTS anomaly_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL,
            container TEXT,
            metric TEXT,
            status TEXT,
            z_score REAL,
            time_to_failure REAL,
            slope REAL,
            message TEXT
        );
    """)
    conn.execute("DROP INDEX IF EXISTS idx_telemetry_search;")
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_telemetry_search 
        ON container_telemetry (container, metric, run_id, is_anomalous, timestamp);
    """)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_telemetry_run 
        ON container_telemetry (container, metric, run_id);
    """)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_telemetry_anom 
        ON container_telemetry (container, metric, is_anomalous);
    """)
    conn.commit()
    conn.close()

def restore_telemetry_cache():
    init_db()
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cutoff_time = time.time() - 60.0
    cursor.execute("""
        SELECT container, metric, timestamp, value 
        FROM container_telemetry 
        WHERE timestamp >= ? 
        ORDER BY timestamp ASC;
    """, (cutoff_time,))
    rows = cursor.fetchall()
    conn.close()
    
    rehydrated_count = 0
    for container, metric, ts, val in rows:
        key = (container, metric)
        if key not in metrics_history:
            metrics_history[key] = deque(maxlen=60)
        metrics_history[key].appendleft((ts, val))
        
        # Warm up Holt states and network history for rehydration
        z_val = None
        ttf_val = None
        slope_val = None
        status = "HEALTHY"
        
        if metric in ENGINE_A_METRICS:
            if metric == "container.memory.percent":
                limit = 100.0
            else:
                limit = memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
            L_t, T_t = update_holt_trend(container, metric, val, ts, limit)
            slope_val = T_t
            if T_t > 0.0:
                ttf_val = (limit - L_t) / T_t
                ttf_val = max(0.0, ttf_val)
                if ttf_val == float('inf'):
                    ttf_val = None
            else:
                ttf_val = None
            
        elif metric in ENGINE_B_METRICS:
            points = list(metrics_history[key])
            n = len(points)
            if n >= 2:
                y_vals = [p[1] for p in points]
                mu = sum(y_vals) / n
                var = sum((x - mu) ** 2 for x in y_vals) / n
                sigma = math.sqrt(var)
                z_val = (val - mu) / (sigma + 0.0001)
        
        if container not in metrics_cache:
            metrics_cache[container] = {}
        metrics_cache[container][metric] = {
            "value": val,
            "anomaly_status": status,
            "z_score": z_val,
            "time_to_failure": ttf_val,
            "slope": slope_val
        }
        rehydrated_count += 1
        
    if rehydrated_count > 0:
        print(f"[DATABASE RECOVERY] Rehydrated {rehydrated_count} metric points into sliding memory caches & Holt's/network trackers.", flush=True)

# Target metric categories
ENGINE_A_METRICS = {
    "container.memory.usage.total",
    "container.memory.percent",
    "container.memory.file"
}

ENGINE_B_METRICS = {
    "container.cpu.utilization",
    "container.network.io.usage.rx_bytes",
    "container.network.io.usage.tx_bytes",
    "container.network.io.usage.rx_dropped",
    "container.network.io.usage.tx_dropped",
    "container.blockio.io_service_bytes_recursive"
}

# Rehydrate memory states on startup
restore_telemetry_cache()

HTML_CONTENT = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>AIOps Predictive Observability Dashboard</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
    <style>
        * {
            box-sizing: border-box;
            margin: 0;
            padding: 0;
        }
        body {
            font-family: 'Inter', sans-serif;
            background-color: #080c14;
            color: #f1f5f9;
            padding: 2rem;
            min-height: 100vh;
        }
        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 1.5rem;
            border-bottom: 1px solid #1e293b;
            padding-bottom: 1rem;
        }
        h1 {
            font-size: 1.8rem;
            font-weight: 600;
            background: linear-gradient(135deg, #38bdf8, #818cf8);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        .status {
            display: flex;
            align-items: center;
            gap: 0.5rem;
            font-size: 0.875rem;
            background: #1e293b;
            padding: 0.5rem 1rem;
            border-radius: 9999px;
            border: 1px solid #334155;
        }
        .status-dot {
            width: 8px;
            height: 8px;
            border-radius: 50%;
            background-color: #ef4444;
            box-shadow: 0 0 8px #ef4444;
        }
        .status-dot.connected {
            background-color: #22c55e;
            box-shadow: 0 0 8px #22c55e;
            animation: pulse 2s infinite;
        }
        @keyframes pulse {
            0% { opacity: 0.6; }
            50% { opacity: 1; }
            100% { opacity: 0.6; }
        }

        /* Summary Banner */
        #summary-bar {
            padding: 1rem 1.5rem;
            border-radius: 8px;
            font-weight: 600;
            font-size: 1.1rem;
            margin-bottom: 1.5rem;
            transition: all 0.5s ease;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }
        #summary-bar.nominal {
            background: rgba(34, 197, 94, 0.1);
            border: 1px solid rgba(34, 197, 94, 0.3);
            color: #4ade80;
        }
        #summary-bar.pending {
            background: rgba(245, 158, 11, 0.1);
            border: 1px solid rgba(245, 158, 11, 0.3);
            color: #fbbf24;
        }
        #summary-bar.critical {
            background: rgba(239, 68, 68, 0.1);
            border: 1px solid rgba(239, 68, 68, 0.3);
            color: #f87171;
            animation: pulse-border 2s infinite;
        }
        @keyframes pulse-border {
            0% { border-color: rgba(239, 68, 68, 0.3); box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.2); }
            50% { border-color: rgba(239, 68, 68, 0.6); box-shadow: 0 0 10px 2px rgba(239, 68, 68, 0.2); }
            100% { border-color: rgba(239, 68, 68, 0.3); box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.2); }
        }

        /* Predictive Alert Log Tray */
        #alert-tray {
            background: rgba(30, 41, 59, 0.2);
            border: 1px solid rgba(255, 255, 255, 0.05);
            border-radius: 12px;
            padding: 1.25rem;
            margin-bottom: 2rem;
            display: none;
        }
        #alert-tray h3 {
            font-size: 0.95rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: #94a3b8;
            margin-bottom: 0.75rem;
        }
        .alert-item {
            background: rgba(239, 68, 68, 0.08);
            border-left: 4px solid #ef4444;
            padding: 0.75rem 1rem;
            border-radius: 0 6px 6px 0;
            margin-bottom: 0.5rem;
            font-size: 0.9rem;
            display: flex;
            justify-content: space-between;
            align-items: center;
        }
        .alert-item.pending {
            background: rgba(245, 158, 11, 0.08);
            border-left-color: #f59e0b;
        }

        /* Main Grid and Cards */
        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(360px, 1fr));
            gap: 1.5rem;
        }
        .card {
            backdrop-filter: blur(12px);
            -webkit-backdrop-filter: blur(12px);
            border-radius: 12px;
            padding: 1.5rem;
            transition: all 0.3s ease;
            box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1);
        }
        .card.healthy {
            border: 1px solid rgba(255, 255, 255, 0.05);
            background: rgba(30, 41, 59, 0.3);
        }
        .card.pending {
            border: 1px solid rgba(245, 158, 11, 0.3);
            background: rgba(245, 158, 11, 0.03);
            animation: card-pulse-amber 2.5s infinite;
        }
        .card.critical {
            border: 1px solid rgba(239, 68, 68, 0.4);
            background: rgba(239, 68, 68, 0.04);
            box-shadow: 0 0 15px 1px rgba(239, 68, 68, 0.15);
            animation: card-pulse-red 2s infinite;
        }
        @keyframes card-pulse-amber {
            0% { border-color: rgba(245, 158, 11, 0.3); }
            50% { border-color: rgba(245, 158, 11, 0.6); }
            100% { border-color: rgba(245, 158, 11, 0.3); }
        }
        @keyframes card-pulse-red {
            0% { border-color: rgba(239, 68, 68, 0.4); box-shadow: 0 0 15px 1px rgba(239, 68, 68, 0.15); }
            50% { border-color: rgba(239, 68, 68, 0.8); box-shadow: 0 0 20px 3px rgba(239, 68, 68, 0.3); }
            100% { border-color: rgba(239, 68, 68, 0.4); box-shadow: 0 0 15px 1px rgba(239, 68, 68, 0.15); }
        }

        .card-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 1.25rem;
            border-bottom: 1px solid rgba(255, 255, 255, 0.05);
            padding-bottom: 0.75rem;
        }
        .card-title {
            font-size: 1.1rem;
            font-weight: 600;
            color: #f8fafc;
        }
        .metric-row {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 0.5rem;
            font-size: 0.9rem;
        }
        .metric-name {
            color: #94a3b8;
            font-weight: 400;
        }
        .metric-value {
            font-weight: 600;
            font-family: monospace;
            color: #f1f5f9;
            transition: color 0.15s ease, text-shadow 0.15s ease;
        }
        .metric-bar-container {
            height: 4px;
            width: 100%;
            background-color: #334155;
            border-radius: 2px;
            overflow: hidden;
            margin-top: 0.1rem;
            margin-bottom: 0.75rem;
        }
        .metric-bar {
            height: 100%;
            background: linear-gradient(90deg, #38bdf8, #818cf8);
            width: 0%;
            transition: width 0.4s ease;
        }
        
        /* Analytics Status Badges */
        .metric-meta {
            font-size: 0.75rem;
            font-weight: 500;
            margin-left: 0.5rem;
            padding: 0.1rem 0.35rem;
            border-radius: 4px;
            display: inline-block;
        }
        .meta-zscore {
            background: rgba(56, 189, 248, 0.1);
            color: #38bdf8;
            border: 1px solid rgba(56, 189, 248, 0.2);
        }
        .meta-zscore.anomalous {
            background: rgba(245, 158, 11, 0.15);
            color: #fbbf24;
            border: 1px solid rgba(245, 158, 11, 0.3);
            font-weight: 600;
        }
        .meta-slope {
            background: rgba(129, 140, 248, 0.1);
            color: #818cf8;
            border: 1px solid rgba(129, 140, 248, 0.2);
            font-size: 0.75rem;
            font-weight: 500;
            padding: 0.1rem 0.35rem;
            border-radius: 4px;
            display: inline-block;
            margin-left: 0.5rem;
        }
        .meta-oom {
            background: rgba(239, 68, 68, 0.15);
            color: #f87171;
            border: 1px solid rgba(239, 68, 68, 0.3);
            font-weight: 600;
            animation: text-pulse 1s infinite alternate;
        }
        @keyframes text-pulse {
            0% { opacity: 0.8; }
            100% { opacity: 1; }
        }

        @keyframes value-flash {
            0% {
                color: #22c55e;
                text-shadow: 0 0 8px rgba(34, 197, 94, 0.6);
            }
            100% {
                color: #f1f5f9;
                text-shadow: none;
            }
        }
        .flash {
            animation: value-flash 0.6s ease-out;
        }
    </style>
</head>
<body>
    <header>
        <h1>📈 Predictive Analytics AIOps Engine</h1>
        <div class="status">
            <div id="status-dot" class="status-dot"></div>
            <span id="status-text">Disconnected</span>
        </div>
    </header>

    <!-- Summary Banner -->
    <div id="summary-bar" class="nominal">
        System Health: Nominal
    </div>

    <!-- Warning Alert Log Tray -->
    <div id="alert-tray">
        <h3>⚠️ Predictive Warnings & Anomalies</h3>
        <div id="alert-list"></div>
    </div>

    <div id="grid" class="grid">
        <!-- Container Cards dynamically populated -->
    </div>

    <script>
        const wsProtocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${wsProtocol}//${window.location.host}/ws`;
        let ws;
        
        const containerMetrics = {};
        
        function connect() {
            ws = new WebSocket(wsUrl);
            const statusDot = document.getElementById('status-dot');
            const statusText = document.getElementById('status-text');
            
            ws.onopen = () => {
                statusDot.className = 'status-dot connected';
                statusText.innerText = 'Connected';
                
                fetch('/v1/cache')
                    .then(res => res.json())
                    .then(data => {
                        Object.keys(data).forEach(container => {
                            Object.keys(data[container]).forEach(metric => {
                                const payload = data[container][metric];
                                updateMetric(
                                    container,
                                    metric,
                                    payload.value,
                                    payload.anomaly_status,
                                    payload.z_score,
                                    payload.time_to_failure,
                                    payload.slope,
                                    false
                                );
                            });
                        });
                    });
            };
            
            ws.onclose = () => {
                statusDot.className = 'status-dot';
                statusText.innerText = 'Disconnected (reconnecting...)';
                setTimeout(connect, 2000);
            };
            
            ws.onmessage = (event) => {
                const data = JSON.parse(event.data);
                updateMetric(
                    data.container,
                    data.metric,
                    data.value,
                    data.anomaly_status,
                    data.z_score,
                    data.time_to_failure,
                    data.slope,
                    true
                );
            };
        }
        
        function formatMetricValue(name, val) {
            if (name.includes('percent')) {
                return `${Number(val).toFixed(2)}%`;
            }
            if (name.includes('utilization')) {
                const pct = val <= 1.0 ? val * 100 : val;
                return `${pct.toFixed(2)}%`;
            }
            if (name.includes('bytes') || name.includes('rx_bytes') || name.includes('tx_bytes')) {
                const bytes = Number(val);
                if (bytes === 0) return '0 B';
                const k = 1024;
                const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
                const i = Math.floor(Math.log(bytes) / Math.log(k));
                return `${parseFloat((bytes / Math.pow(k, i)).toFixed(2))} ${sizes[i]}`;
            }
            return Number(val) % 1 === 0 ? val : Number(val).toFixed(3);
        }
        
        function getCleanMetricName(name) {
            const parts = name.split('.');
            if (parts.length > 1) {
                if (parts[0] === 'container') {
                    parts.shift();
                }
            }
            return parts.map(part => part.charAt(0).toUpperCase() + part.slice(1)).join(' ');
        }
        
        function formatSlope(name, val) {
            const slopeVal = Number(val);
            if (Math.abs(slopeVal) < 0.0001) {
                return 'Stable';
            }
            if (name.includes('percent')) {
                return `${slopeVal >= 0 ? '+' : ''}${slopeVal.toFixed(4)}%/s`;
            }
            const bytes = Math.abs(slopeVal);
            const sign = slopeVal >= 0 ? '+' : '-';
            const k = 1024;
            const sizes = ['B/s', 'KB/s', 'MB/s', 'GB/s'];
            const i = Math.floor(Math.log(bytes) / Math.log(k));
            return `${sign}${parseFloat((bytes / Math.pow(k, i)).toFixed(2))} ${sizes[i]}`;
        }

        function updateMetric(container, metric, value, status, z_score, time_to_failure, slope, triggerFlash = true) {
            if (!containerMetrics[container]) {
                containerMetrics[container] = {};
            }
            containerMetrics[container][metric] = { status, z_score, time_to_failure, slope, value };

            const grid = document.getElementById('grid');
            let cardId = `card-${container}`;
            let card = document.getElementById(cardId);
            
            if (!card) {
                card = document.createElement('div');
                card.id = cardId;
                card.className = 'card healthy';
                card.innerHTML = `
                    <div class="card-header">
                        <span class="card-title">${container}</span>
                    </div>
                    <div id="metrics-${container}"></div>
                `;
                grid.appendChild(card);
            }
            
            const metricsContainer = document.getElementById(`metrics-${container}`);
            let metricId = `metric-${container}-${metric.replace(/\./g, '-')}`;
            let metricRow = document.getElementById(metricId);
            
            const formattedVal = formatMetricValue(metric, value);
            const isPercent = metric.includes('percent') || metric.includes('utilization');
            let percentValue = 0;
            if (isPercent) {
                percentValue = metric.includes('utilization') && value <= 1.0 ? value * 100 : value;
            }
            
            let metaBadge = '';
            if (time_to_failure !== null && time_to_failure !== undefined) {
                const mins = Math.floor(time_to_failure / 60);
                const secs = Math.floor(time_to_failure % 60);
                metaBadge = `<span class="metric-meta meta-oom">OOM: ${mins}m ${secs}s</span>`;
            } else if (slope !== null && slope !== undefined) {
                const formattedSlope = formatSlope(metric, slope);
                metaBadge = `<span class="metric-meta meta-slope">${formattedSlope}</span>`;
            } else if (z_score !== null && z_score !== undefined) {
                const isAnom = Math.abs(z_score) > 3.0;
                metaBadge = `<span class="metric-meta meta-zscore ${isAnom ? 'anomalous' : ''}">${z_score >= 0 ? '+' : ''}${Number(z_score).toFixed(1)} Z</span>`;
            }

            if (!metricRow) {
                metricRow = document.createElement('div');
                metricRow.id = metricId;
                metricRow.innerHTML = `
                    <div class="metric-row">
                        <span class="metric-name">${getCleanMetricName(metric)} ${metaBadge}</span>
                        <span id="val-${metricId}" class="metric-value">${formattedVal}</span>
                    </div>
                    ${isPercent ? `<div class="metric-bar-container"><div id="bar-${metricId}" class="metric-bar" style="width: ${percentValue}%"></div></div>` : ''}
                `;
                metricsContainer.appendChild(metricRow);
            } else {
                const nameLabel = metricRow.querySelector('.metric-name');
                if (nameLabel) {
                    nameLabel.innerHTML = `${getCleanMetricName(metric)} ${metaBadge}`;
                }

                const valElem = document.getElementById(`val-${metricId}`);
                valElem.innerText = formattedVal;
                
                if (triggerFlash) {
                    valElem.classList.remove('flash');
                    void valElem.offsetWidth; 
                    valElem.classList.add('flash');
                }
                
                if (isPercent) {
                    const barElem = document.getElementById(`bar-${metricId}`);
                    if (barElem) {
                        barElem.style.width = `${percentValue}%`;
                    }
                }
            }

            recalculateHealthStates();
        }

        function getNaturalLanguageMessage(container, metric, mInfo, isCritical) {
            const cleanMetricName = getCleanMetricName(metric).toLowerCase();
            let metricDesc = cleanMetricName;
            
            if (cleanMetricName.includes("cpu")) {
                metricDesc = "CPU workload";
            } else if (cleanMetricName.includes("rx_bytes") || cleanMetricName.includes("rx bytes")) {
                metricDesc = "incoming network traffic";
            } else if (cleanMetricName.includes("tx_bytes") || cleanMetricName.includes("tx bytes")) {
                metricDesc = "outgoing network traffic";
            } else if (cleanMetricName.includes("dropped")) {
                metricDesc = "network packet drops rate";
            } else if (cleanMetricName.includes("blockio") || cleanMetricName.includes("read/write")) {
                metricDesc = "disk read/write rate";
            } else if (cleanMetricName.includes("memory")) {
                metricDesc = "memory usage";
            }

            if (mInfo.status === 'PENDING_DECAY') {
                return `⏳ <strong>Deceleration Notice:</strong> The service <strong>"${container}"</strong> is near resource limits, but growth rate is decelerating (stabilizing).`;
            }

            if (mInfo.time_to_failure !== null && mInfo.time_to_failure !== undefined) {
                const mins = Math.floor(mInfo.time_to_failure / 60);
                const secs = Math.floor(mInfo.time_to_failure % 60);
                const timeStr = mins > 0 ? `${mins} minutes and ${secs} seconds` : `${secs} seconds`;
                if (isCritical) {
                    return `🚨 <strong>Critical:</strong> The service <strong>"${container}"</strong> is leaking memory too quickly and is projected to crash (Out-Of-Memory) in <strong>${timeStr}</strong>!`;
                } else {
                    return `⏳ <strong>Warning:</strong> The service <strong>"${container}"</strong> is showing a steady memory climb, risking a crash in approximately <strong>${timeStr}</strong>.`;
                }
            } else {
                const direction = mInfo.z_score >= 0 ? "surge" : "drop";
                if (isCritical) {
                    return `⚡ <strong>Critical Alert:</strong> The service <strong>"${container}"</strong> is experiencing an extreme, sustained ${direction} in its <strong>${metricDesc}</strong> (deviating by ${Math.abs(mInfo.z_score).toFixed(1)} standard deviations from its baseline).`;
                } else {
                    return `🔍 <strong>Notice:</strong> The service <strong>"${container}"</strong> is showing a temporary ${direction} in its <strong>${metricDesc}</strong> compared to its normal activity baseline.`;
                }
            }
        }

        function recalculateHealthStates() {
            let totalCritical = 0;
            let totalPending = 0;
            const alertList = document.getElementById('alert-list');
            const alertTray = document.getElementById('alert-tray');
            
            alertList.innerHTML = '';
            
            Object.keys(containerMetrics).forEach(container => {
                let cardOverallStatus = 'HEALTHY';
                
                Object.keys(containerMetrics[container]).forEach(metric => {
                    const mInfo = containerMetrics[container][metric];
                    
                    if (mInfo.status === 'CRITICAL_ALERT') {
                        cardOverallStatus = 'CRITICAL';
                        totalCritical++;
                        
                        const div = document.createElement('div');
                        div.className = 'alert-item critical';
                        div.innerHTML = `<span>${getNaturalLanguageMessage(container, metric, mInfo, true)}</span>`;
                        alertList.appendChild(div);
                    } else if (mInfo.status === 'PENDING_ANOMALY' || mInfo.status === 'PENDING_DECAY') {
                        if (cardOverallStatus !== 'CRITICAL') {
                            cardOverallStatus = 'PENDING';
                        }
                        totalPending++;
                        
                        const div = document.createElement('div');
                        div.className = 'alert-item pending';
                        div.innerHTML = `<span>${getNaturalLanguageMessage(container, metric, mInfo, false)}</span>`;
                        alertList.appendChild(div);
                    }
                });

                const card = document.getElementById(`card-${container}`);
                if (card) {
                    card.className = `card ${cardOverallStatus.toLowerCase()}`;
                }
            });

            const summaryBar = document.getElementById('summary-bar');
            if (totalCritical > 0) {
                summaryBar.className = 'critical';
                summaryBar.innerHTML = `🚨 Active Threats: ${totalCritical} Critical Predictions Detected`;
                alertTray.style.display = 'block';
            } else if (totalPending > 0) {
                summaryBar.className = 'pending';
                summaryBar.innerHTML = `⚠️ System Health Warning: ${totalPending} Pending Anomalies Detected`;
                alertTray.style.display = 'block';
            } else {
                summaryBar.className = 'nominal';
                summaryBar.innerHTML = '✅ System Health: Nominal';
                alertTray.style.display = 'none';
            }
        }
        
        connect();
    </script>
</body>
</html>
"""

def extract_attribute_value(val_obj):
    if not isinstance(val_obj, dict):
        return str(val_obj)
    for field in ["stringValue", "intValue", "doubleValue", "boolValue"]:
        if field in val_obj:
            return val_obj[field]
    for k, v in val_obj.items():
        return v
    return None

def get_attributes(obj):
    attrs = {}
    if not obj or "attributes" not in obj:
        return attrs
    for attr in obj.get("attributes", []):
        key = attr.get("key")
        val_obj = attr.get("value")
        if key and val_obj is not None:
            attrs[key] = extract_attribute_value(val_obj)
    return attrs



@app.get("/", response_class=HTMLResponse)
async def get_dashboard():
    try:
        with open("watcher_agent_wireframe.html", "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read(), status_code=200)
    except Exception as e:
        return HTMLResponse(content=f"<h3>Error loading dashboard: {str(e)}</h3>", status_code=500)

def inject_otel_collector_content(content: str, networks: list) -> str:
    def inject_otel_collector_string(yaml_content: str, nets: list) -> str:
        lines = yaml_content.splitlines()
        output = []
        injected = False
        
        networks_section = ""
        if nets:
            networks_section = "\n    networks:\n" + "\n".join([f"      - {net}" for net in nets])
            
        otel_service = f"""  otel-collector:
    image: otel/opentelemetry-collector-contrib:latest
    container_name: otel-collector
    user: "0:0"
    command: ["--config=/etc/otelcol/config.yaml"]
    volumes:
      - ./otel-collector-config.yaml:/etc/otelcol/config.yaml:ro
      - /var/run/docker.sock:/var/run/docker.sock:ro
    ports:
      - "4317:4317"
      - "4318:4318"
    extra_hosts:
      - "host.docker.internal:host-gateway"{networks_section}"""
      
        for line in lines:
            output.append(line)
            if line.strip().startswith("services:"):
                output.append(otel_service)
                injected = True
                
        if not injected:
            output.append("services:")
            output.append(otel_service)
            
        return "\n".join(output)

    try:
        import yaml
        data = yaml.safe_load(content)
        if not data:
            data = {}
        if 'services' not in data:
            data['services'] = {}
            
        otel_service = {
            'image': 'otel/opentelemetry-collector-contrib:latest',
            'container_name': 'otel-collector',
            'user': '0:0',
            'command': ['--config=/etc/otelcol/config.yaml'],
            'volumes': [
                './otel-collector-config.yaml:/etc/otelcol/config.yaml:ro',
                '/var/run/docker.sock:/var/run/docker.sock:ro'
            ],
            'ports': [
                '4317:4317',
                '4318:4318'
            ],
            'extra_hosts': [
                'host.docker.internal:host-gateway'
            ]
        }
        
        if networks:
            otel_service['networks'] = networks
            
        data['services']['otel-collector'] = otel_service
        return yaml.safe_dump(data, default_flow_style=False)
    except Exception:
        return inject_otel_collector_string(content, networks)

@app.post("/v1/onboard")
async def onboard_application(
    app_name: str = Form(...),
    app_desc: str = Form(""),
    deploy_type: str = Form(...),
    file: UploadFile = File(...)
):
    try:
        # Clear all global in-memory state so that we start clean
        metrics_cache.clear()
        container_history.clear()
        container_names.clear()
        metrics_history.clear()
        memory_limits.clear()
        alert_counters.clear()
        pending_decay_counters.clear()
        extreme_ticks_counters.clear()
        alert_states.clear()
        oom_predictions.clear()
        z_scores_tracker.clear()
        memory_slopes_tracker.clear()
        holt_states.clear()

        content_bytes = await file.read()
        content = content_bytes.decode("utf-8")
        
        # Parse and scan services & networks inside the uploaded compose file
        services = []
        networks = []
        try:
            import yaml
            parsed = yaml.safe_load(content)
            if parsed and isinstance(parsed, dict):
                if "services" in parsed and isinstance(parsed["services"], dict):
                    for svc_key, svc_val in parsed["services"].items():
                        if isinstance(svc_val, dict) and "container_name" in svc_val:
                            services.append(svc_val["container_name"])
                        else:
                            services.append(svc_key)
                if "networks" in parsed and isinstance(parsed["networks"], dict):
                    networks = list(parsed["networks"].keys())
        except Exception:
            lines = content.splitlines()
            in_services = False
            in_networks = False
            current_svc_idx = -1
            for line in lines:
                if line.strip().startswith("services:"):
                    in_services = True
                    in_networks = False
                    continue
                elif line.strip().startswith("networks:"):
                    in_networks = True
                    in_services = False
                    continue
                
                if in_services:
                    if line.startswith("  ") and not line.startswith("    ") and ":" in line:
                        svc = line.split(":")[0].strip()
                        if svc:
                            services.append(svc)
                            current_svc_idx = len(services) - 1
                    elif line.startswith("    ") and "container_name:" in line:
                        parts = line.split("container_name:")
                        if len(parts) > 1:
                            cname = parts[1].strip().strip('"').strip("'")
                            if cname and current_svc_idx >= 0:
                                services[current_svc_idx] = cname
                    elif line.strip() and not line.startswith("  "):
                        in_services = False
                elif in_networks:
                    if line.startswith("  ") and not line.startswith("    ") and ":" in line:
                        net = line.split(":")[0].strip()
                        if net:
                            networks.append(net)
                    elif line.strip() and not line.startswith("  "):
                        in_networks = False
        
        # Inject otel-collector service linked to existing networks
        new_content = inject_otel_collector_content(content, networks)
        
        # Write it back to the file system (docker-compose.yml)
        with open("docker-compose.yml", "w", encoding="utf-8") as f:
            f.write(new_content)
            
        # Write otel-collector-config.yaml if missing
        import os
        if not os.path.exists("otel-collector-config.yaml"):
            config_content = """receivers:
  docker_stats:
    endpoint: unix:///var/run/docker.sock
    collection_interval: 2s

processors:
  batch:
    timeout: 1s

exporters:
  otlphttp/watcher:
    endpoint: http://host.docker.internal:8000/v1/metrics
    encoding: json
    compression: none

service:
  pipelines:
    metrics:
      receivers: [docker_stats]
      processors: [batch]
      exporters: [otlphttp/watcher]
  telemetry:
    logs:
      level: info
"""
            with open("otel-collector-config.yaml", "w", encoding="utf-8") as f:
                f.write(config_content)
                
        # Clear global cache to start completely fresh
        metrics_cache.clear()
        metrics_history.clear()
        holt_states.clear()
        container_history.clear()
        
        # Run docker compose up -d to start all containers and the collector
        import subprocess
        compose_cmd = ["docker", "compose", "up", "-d"]
        try:
            subprocess.run(compose_cmd, capture_output=True, text=True, check=True)
            msg = "OTel Collector successfully injected and docker compose stack deployed"
        except subprocess.CalledProcessError as e:
            # Return success with warning if docker compose failed (e.g. due to missing build paths on this host)
            err_msg = e.stderr or e.stdout or str(e)
            msg = f"OTel Collector injected and saved to compose file, but compose up returned warning: {err_msg.strip()}"
            print(f"Docker compose up warning: {err_msg}", flush=True)
        
        return {
            "status": "success",
            "message": msg,
            "scanned_services": services
        }
    except Exception as e:
        return {
            "status": "error",
            "message": str(e)
        }

@app.get("/v1/cache")
async def get_cache():
    return metrics_cache

@app.post("/v1/clear")
async def clear_cache():
    try:
        metrics_cache.clear()
        container_history.clear()
        container_names.clear()
        metrics_history.clear()
        memory_limits.clear()
        alert_counters.clear()
        pending_decay_counters.clear()
        extreme_ticks_counters.clear()
        alert_states.clear()
        oom_predictions.clear()
        z_scores_tracker.clear()
        memory_slopes_tracker.clear()
        holt_states.clear()
        return {"status": "success", "message": "All caches cleared successfully"}
    except Exception as e:
        return {"status": "error", "message": str(e)}

@app.post("/v1/metrics")
@app.post("/v1/metrics/v1/metrics")
async def receive_metrics(request: Request):
    try:
        body = await request.body()
        content_encoding = request.headers.get("content-encoding", "")
        if "gzip" in content_encoding or (len(body) > 2 and body[0] == 0x1f and body[1] == 0x8b):
            body = gzip.decompress(body)
        payload = json.loads(body.decode("utf-8"))
    except Exception as e:
        return {"status": "error", "message": f"Invalid body: {str(e)}"}

    # Temporary dictionaries to hold current metrics from this JSON frame
    now_ts = time.time()
    current_cpu_totals = {}
    current_system_totals = {}
    
    # Store tuples of (container_name, metric_name, value) to process analytics on at the end of loop
    processed_inputs: List[Tuple[str, str, float]] = []

    resource_metrics = payload.get("resourceMetrics", [])
    for rm in resource_metrics:
        resource = rm.get("resource", {})
        res_attrs = get_attributes(resource)
        
        container_id = res_attrs.get("container.id")
        container_name = res_attrs.get("container.name") or res_attrs.get("service.name") or "unknown"
        
        # Exclude the OTel Collector itself from the monitoring metrics
        if "otel" in container_name.lower() or "collector" in container_name.lower():
            continue
            
        if container_id and container_name != "unknown":
            container_names[container_id] = container_name
            
        scope_metrics = rm.get("scopeMetrics", [])
        for sm in scope_metrics:
            metrics = sm.get("metrics", [])
            for metric in metrics:
                metric_name = metric.get("name", "unknown")
                

                
                data_points = []
                if "gauge" in metric:
                    data_points = metric["gauge"].get("dataPoints", [])
                elif "sum" in metric:
                    data_points = metric["sum"].get("dataPoints", [])
                
                for dp in data_points:
                    dp_attrs = get_attributes(dp)
                    
                    cid = dp_attrs.get("container.id") or container_id
                    
                    if cid and container_name != "unknown":
                        container_names[cid] = container_name
                        
                    val = None
                    if "asDouble" in dp:
                        val = dp["asDouble"]
                    elif "asInt" in dp:
                        try:
                            val = int(dp["asInt"])
                        except (ValueError, TypeError):
                            val = dp["asInt"]
                            
                    if val is not None and cid:
                        name_to_use = container_names.get(cid, cid)
                        
                        try:
                            # Dynamic memory usage limit capture
                            if metric_name == "container.memory.usage.limit":
                                memory_limits[name_to_use] = float(val)
                                processed_inputs.append((name_to_use, metric_name, float(val), cid))

                            # Capture raw CPU usages
                            if metric_name == "container.cpu.usage.total":
                                current_cpu_totals[cid] = val
                                time_nano_str = dp.get("timeUnixNano")
                                if time_nano_str:
                                    current_system_totals[cid] = float(time_nano_str)
                            
                            # Process and map other metrics (e.g. memory, network, etc.)
                            if metric_name not in ("container.cpu.usage.total", "container.cpu.usage.system", "system.cpu.usage"):
                                if metric_name in (
                                    "container.network.io.usage.rx_bytes",
                                    "container.network.io.usage.tx_bytes",
                                    "container.network.io.usage.rx_dropped",
                                    "container.network.io.usage.tx_dropped",
                                    "container.blockio.io_service_bytes_recursive"
                                ):
                                    history_key = (name_to_use, metric_name)
                                    rate = 0.0
                                    if history_key in network_history:
                                        prev_val, prev_ts = network_history[history_key]
                                        delta_val = float(val) - prev_val
                                        delta_t = now_ts - prev_ts
                                        if delta_t > 0.0:
                                            rate = max(0.0, delta_val / delta_t)
                                    network_history[history_key] = (float(val), now_ts)
                                    processed_inputs.append((name_to_use, metric_name, rate, cid))
                                else:
                                    processed_inputs.append((name_to_use, metric_name, float(val), cid))
                        except (ValueError, TypeError):
                            # Ignore and skip parsing errors gracefully
                            continue

    # CPU Delta Calculation & Push to deque
    for cid in current_cpu_totals:
        if cid in current_system_totals:
            curr_cpu = current_cpu_totals[cid]
            curr_sys = current_system_totals[cid]
            
            if cid in container_history:
                prev_cpu, prev_sys = container_history[cid]
                
                delta_cpu = curr_cpu - prev_cpu
                delta_system = curr_sys - prev_sys
                
                # Rule: if delta_cpu is 0 or extremely close to 0 (background noise threshold), force 0.0% immediately
                if delta_cpu <= 1000000:
                    realtime_cpu_percentage = 0.0
                else:
                    if delta_system > 0:
                        realtime_cpu_percentage = (delta_cpu / delta_system) * 100.0
                    else:
                        realtime_cpu_percentage = 0.0
                        
                realtime_cpu_percentage = max(0.0, min(100.0, realtime_cpu_percentage))
                name_to_use = container_names.get(cid, cid)
                
                # Append computed CPU utilization value to processed inputs list
                processed_inputs.append((name_to_use, "container.cpu.utilization", realtime_cpu_percentage, cid))
            container_history[cid] = (curr_cpu, curr_sys)

    # Process sliding windows and execute analytical engines
    now_ts = time.time()
    evaluated_anomalies = {}
    for container, metric, value, cid in processed_inputs:
        history_key = (container, metric)
        if history_key not in metrics_history:
            metrics_history[history_key] = deque(maxlen=60)
            
        # Append point to the front of deque
        metrics_history[history_key].appendleft((now_ts, value))
        
        is_anomalous = False
        z_score_val = None
        time_to_failure_val = None
        slope_val = None
        absolute_breached = False

        try:
            # Pathway 1: Memory Metrics (Engine A)
            if metric in ENGINE_A_METRICS:
                if metric == "container.memory.percent":
                    limit = 100.0
                else:
                    limit = memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
                
                L_t, T_t = update_holt_trend(container, metric, value, now_ts, limit)
                slope_val = T_t
                memory_slopes_tracker[history_key] = T_t
                
                # TTF Calculation
                if T_t > 0.0:
                    time_to_failure_val = (limit - L_t) / T_t
                    time_to_failure_val = max(0.0, time_to_failure_val)
                else:
                    time_to_failure_val = float('inf')
                
                oom_predictions[history_key] = time_to_failure_val
                
                # Layer B Memory Condition: (Level >= 90% Limit) OR (TTF < 900 seconds)
                is_anomalous = (L_t >= 0.90 * limit) or (time_to_failure_val < 900.0)

            # Pathway 2: Volatile Metrics (Engine B)
            elif metric in ENGINE_B_METRICS:
                mu_long, sigma_long = get_time_of_day_context(container, metric, now_ts, cid)
                
                # Dynamic Noise Floor Rule: prevents alert hypersensitivity on low-traffic/idle states
                if "bytes" in metric and sigma_long < 100000.0:  # 100 KB/s floor for bytes
                    sigma_long = 100000.0
                elif "utilization" in metric and sigma_long < 5.0:  # 5% CPU floor
                    sigma_long = 5.0
                elif "dropped" in metric and sigma_long < 5.0:  # 5 dropped packets floor
                    sigma_long = 5.0
                
                # Insulated Z-Score with division epsilon floor safety
                z_score_val = (value - mu_long) / (sigma_long + 0.0001)
                z_scores_tracker[history_key] = z_score_val
                
                # Dual-Signal Saturation Engine
                if metric == "container.cpu.utilization":
                    if value >= 85.0:
                        absolute_breached = True
                elif metric in ("container.network.io.usage.rx_bytes", "container.network.io.usage.tx_bytes"):
                    rate = value
                    # Compute network capacity utilization against default 100 MB/s limit
                    network_capacity_limit = 100.0 * 1024.0 * 1024.0
                    capacity_util = rate / network_capacity_limit
                    if capacity_util >= 0.90:
                        absolute_breached = True
                
                # Layer B Volatile Condition: Only flag positive surges (Z-score > 3.0) or Absolute limit breach
                is_anomalous = (z_score_val > 3.0) or absolute_breached

            # Engine C Governor Logic
            # Layer A: Proximity-Based Adaptive Debouncing (Determine Required Ticks)
            required_ticks = 3
            if metric in ENGINE_A_METRICS:
                state = holt_states.get(history_key)
                L_t = state["level"] if state else value
                if metric == "container.memory.percent":
                    limit = 100.0
                else:
                    limit = memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
                if L_t >= 0.90 * limit:
                    required_ticks = 1
                else:
                    required_ticks = 3
            elif metric == "container.cpu.utilization":
                is_extreme = z_score_val is not None and abs(z_score_val) > Z_SCORE_EXTREME_THRESHOLD
                if is_extreme:
                    extreme_ticks_counters[history_key] = extreme_ticks_counters.get(history_key, 0) + 1
                else:
                    extreme_ticks_counters[history_key] = 0
                has_sustained_extreme = extreme_ticks_counters.get(history_key, 0) >= 2
                if value >= 85.0 or has_sustained_extreme:
                    required_ticks = 3
                else:
                    required_ticks = 10
            elif metric in ("container.network.io.usage.rx_bytes", "container.network.io.usage.tx_bytes"):
                rate = value
                network_capacity_limit = 100.0 * 1024.0 * 1024.0
                capacity_util = rate / network_capacity_limit
                if capacity_util >= 0.90:
                    required_ticks = 2
                else:
                    required_ticks = 3

            # Layer C: Trend Deceleration Override Gate (Step-Plateau Suppressor)
            # Layer D: State Promotion & Flicker Control
            previous_status = "HEALTHY"
            if container in metrics_cache and metric in metrics_cache[container]:
                previous_status = metrics_cache[container][metric].get("anomaly_status", "HEALTHY")

            status = "HEALTHY"
            if is_anomalous:
                if previous_status == "CRITICAL_ALERT":
                    status = "CRITICAL_ALERT"
                elif metric in ENGINE_A_METRICS:
                    state = holt_states.get(history_key)
                    T_t = state["trend"] if state else 0.0
                    T_prev = state["last_trend"] if state else 0.0
                    
                    # Local Window Range Gate for Noise-Insulated Flatness Check
                    is_flat = False
                    if len(metrics_history[history_key]) >= 3:
                        window_vals = [metrics_history[history_key][i][1] for i in range(3)]
                        is_flat = (max(window_vals) - min(window_vals)) <= PLATEAU_NOISE_THRESHOLD_FRACTION * limit
                    
                    decay_count = pending_decay_counters.get(history_key, 0)
                    
                    # Step-Plateau Suppressor with 90% ceiling limit and timeout
                    if T_t < T_prev and is_flat and L_t < PLATEAU_SUPPRESSION_MAX_LEVEL * limit and decay_count < PENDING_DECAY_TIMEOUT_TICKS:
                        status = "PENDING_DECAY"
                        pending_decay_counters[history_key] = decay_count + 1
                    else:
                        pending_decay_counters[history_key] = 0
                        alert_counters[history_key] = alert_counters.get(history_key, 0) + 1
                        if alert_counters[history_key] >= required_ticks:
                            status = "CRITICAL_ALERT"
                        else:
                            status = "PENDING_ANOMALY"
                else:
                    alert_counters[history_key] = alert_counters.get(history_key, 0) + 1
                    if alert_counters[history_key] >= required_ticks:
                        status = "CRITICAL_ALERT"
                    else:
                        status = "PENDING_ANOMALY"
            else:
                alert_counters[history_key] = 0
                pending_decay_counters[history_key] = 0
                extreme_ticks_counters[history_key] = 0
                status = "HEALTHY"
                oom_predictions.pop(history_key, None)

            alert_states[history_key] = status
            evaluated_anomalies[history_key] = 1 if is_anomalous else 0
            
            # Save to Cache with metadata parameters (cleanly clamp time_to_failure and avoid Infinity in JSON)
            z_val = z_score_val if metric in ENGINE_B_METRICS else None
            ttf_val = None if (time_to_failure_val is None or time_to_failure_val == float('inf')) else time_to_failure_val
            
            if container not in metrics_cache:
                metrics_cache[container] = {}
            metrics_cache[container][metric] = {
                "value": value,
                "anomaly_status": status,
                "z_score": z_val,
                "time_to_failure": ttf_val,
                "slope": slope_val
            }

            # Alert Transition Database Logging (Only log CRITICAL_ALERT and its recovery)
            should_log = False
            log_status = status
            
            if status == "CRITICAL_ALERT" and previous_status != "CRITICAL_ALERT":
                should_log = True
                log_status = "CRITICAL_ALERT"
            elif status == "HEALTHY" and previous_status == "CRITICAL_ALERT":
                should_log = True
                log_status = "RECOVERED"
                
            if should_log:
                try:
                    conn = sqlite3.connect(DB_FILE)
                    conn.execute("PRAGMA journal_mode=WAL;")
                    conn.execute("PRAGMA synchronous=NORMAL;")
                    
                    # Generate natural language message matching UI output format
                    clean_metric_name = metric.split('.')[-1]
                    if "cpu" in clean_metric_name:
                        metric_desc = "CPU workload"
                    elif "rx_bytes" in clean_metric_name or "rx bytes" in clean_metric_name:
                        metric_desc = "incoming network traffic"
                    elif "tx_bytes" in clean_metric_name or "tx bytes" in clean_metric_name:
                        metric_desc = "outgoing network traffic"
                    elif "dropped" in clean_metric_name:
                        metric_desc = "network packet drops rate"
                    elif "blockio" in clean_metric_name or "read/write" in clean_metric_name:
                        metric_desc = "disk read/write rate"
                    else:
                        metric_desc = clean_metric_name
                        
                    if log_status == "RECOVERED":
                        msg = f"Recovered: The service '{container}' has returned to normal operations. The critical alert on its {metric_desc} has been cleared."
                    else:
                        if ttf_val is not None:
                            mins = int(ttf_val // 60)
                            secs = int(ttf_val % 60)
                            time_str = f"{mins} minutes and {secs} seconds" if mins > 0 else f"{secs} seconds"
                            msg = f"Critical Alert: The service '{container}' is leaking memory and projected to crash in {time_str}!"
                        else:
                            direction = "surge" if (z_val and z_val >= 0) else "drop"
                            if absolute_breached:
                                msg = f"Critical Alert: The service '{container}' has breached its absolute resource utilization limits on its {metric_desc}."
                            else:
                                msg = f"Critical Alert: The service '{container}' is experiencing an extreme, sustained {direction} in its {metric_desc}."
                    
                    conn.execute("""
                        INSERT INTO anomaly_alerts (timestamp, container, metric, status, z_score, time_to_failure, slope, message)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                    """, (now_ts, container, metric, log_status, z_val, ttf_val, slope_val, msg))
                    conn.commit()
                    conn.close()
                except Exception as db_err:
                    print(f"Database error writing alert log: {str(db_err)}", flush=True)

            # Terminal printing for visibility
            if status != "HEALTHY":
                warn_lbl = status
                if ttf_val is not None:
                    mins = int(ttf_val // 60)
                    secs = int(ttf_val % 60)
                    print(f"⚠️ [{warn_lbl} OOM PREDICTION] Service: {container} | Metric: {metric} | Crash in {mins}m {secs}s", flush=True)
                elif z_val is not None:
                    print(f"⚡ [{warn_lbl} ANOMALY DETECTED] Service: {container} | Metric: {metric} | Dev: {z_val:+.1f} Z-Score", flush=True)
                else:
                    print(f"⚠️ [{warn_lbl} ANOMALY DETECTED] Service: {container} | Metric: {metric}", flush=True)

            # Broadcast the metrics update frame to UI via WebSockets
            await manager.broadcast({
                "container": container,
                "metric": metric,
                "value": value,
                "anomaly_status": status,
                "z_score": z_val,
                "time_to_failure": ttf_val,
                "slope": slope_val
            })
        except Exception as e:
            print(f"Error processing analytics for {container} - {metric}: {str(e)}", flush=True)
            continue

    # Bulk transaction write of raw telemetry to SQLite & run 2-day TTL pruning
    if processed_inputs:
        try:
            conn = sqlite3.connect(DB_FILE)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            cursor = conn.cursor()
            
            # Insert telemetry points
            insert_data = [
                (now_ts, c, m, v, evaluated_anomalies.get((c, m), 0), run_id)
                for c, m, v, run_id in processed_inputs
            ]
            cursor.executemany("""
                INSERT INTO container_telemetry (timestamp, container, metric, value, is_anomalous, run_id) 
                VALUES (?, ?, ?, ?, ?, ?);
            """, insert_data)
            
            # Prune metrics older than 8 days (691,200 seconds)
            retention_cutoff = now_ts - 691200
            cursor.execute("DELETE FROM container_telemetry WHERE timestamp < ?;", (retention_cutoff,))
            
            conn.commit()
            conn.close()
        except Exception as db_err:
            print(f"Database error writing telemetry metrics: {str(db_err)}", flush=True)

    return {"status": "success"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
