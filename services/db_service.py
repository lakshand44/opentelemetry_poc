import sqlite3
import time
import datetime
import math
from collections import deque
from typing import Tuple, Dict

import config
from core import state

def init_db():
    conn = sqlite3.connect(config.DB_FILE)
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
            severity TEXT,
            z_score REAL,
            time_to_failure REAL,
            slope REAL,
            message TEXT
        );
    """)
    try:
        conn.execute("ALTER TABLE anomaly_alerts ADD COLUMN severity TEXT;")
    except sqlite3.OperationalError:
        pass
    try:
        conn.execute("ALTER TABLE anomaly_alerts ADD COLUMN resolved INTEGER DEFAULT 0;")
    except sqlite3.OperationalError:
        pass
    conn.execute("""
        CREATE TABLE IF NOT EXISTS user_audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp REAL,
            action_type TEXT,
            details TEXT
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

def get_time_of_day_context(container: str, metric: str, current_time: float, run_id: str) -> Tuple[float, float]:
    # Calculate 30-minute localized historical time-of-day slot (0-47) in UTC timezone
    now_dt = datetime.datetime.fromtimestamp(current_time, datetime.timezone.utc)
    slot = (now_dt.hour * 60 + now_dt.minute) // 30
    
    matrix_key = (container, metric, slot)
    if matrix_key in state.TOD_CONTEXT_MATRIX:
        return state.TOD_CONTEXT_MATRIX[matrix_key]
        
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
        conn = sqlite3.connect(config.DB_FILE)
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
        
    if len(rows) >= config.MIN_TOD_SAMPLES:
        values = [r[0] for r in rows]
        n = len(values)
        mu = sum(values) / n
        variance = sum((x - mu) ** 2 for x in values) / n
        sigma = math.sqrt(variance)
        return mu, sigma
    else:
        # Defaults if insufficient history
        if "cpu.utilization" in metric:
            return 20.0, 10.0
        elif "dropped" in metric:
            return 0.0, 1.0
        elif "bytes" in metric:
            return 100000.0, 50000.0
        else:
            return 0.0, 1.0

def restore_telemetry_cache():
    # Import locally to avoid circular dependencies
    from core.engines import normalize_and_classify_metric, update_holt_trend
    
    init_db()
    # Load discovered assets from SQLite
    state.discovered_assets = load_discovered_assets()
    
    conn = sqlite3.connect(config.DB_FILE)
    cursor = conn.cursor()
    cutoff_time = time.time() - 3600.0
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
        metric, engine = normalize_and_classify_metric(metric)
        key = (container, metric)
        if key not in state.metrics_history:
            state.metrics_history[key] = deque(maxlen=60)
        state.metrics_history[key].appendleft((ts, val))
        
        # Warm up Holt states and network history for rehydration
        z_val = None
        ttf_val = None
        slope_val = None
        status = "HEALTHY"
        
        if metric in config.ENGINE_A_METRICS:
            if metric == "container.memory.percent":
                limit = 100.0
            else:
                limit = state.memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
            L_t, T_t = update_holt_trend(container, metric, val, ts, limit)
            slope_val = T_t
            if T_t > 0.0:
                ttf_val = (limit - L_t) / T_t
                ttf_val = max(0.0, ttf_val)
                if ttf_val == float('inf'):
                    ttf_val = None
            else:
                ttf_val = None
            
        elif metric in config.ENGINE_B_METRICS:
            points = list(state.metrics_history[key])
            n = len(points)
            if n >= 2:
                y_vals = [p[1] for p in points]
                mu = sum(y_vals) / n
                var = sum((x - mu) ** 2 for x in y_vals) / n
                sigma = math.sqrt(var)
                z_val = (val - mu) / (sigma + 0.0001)
        
        if container not in state.metrics_cache:
            state.metrics_cache[container] = {}
        state.metrics_cache[container][metric] = {
            "value": val,
            "anomaly_status": status,
            "z_score": z_val,
            "time_to_failure": ttf_val,
            "slope": slope_val
        }
        rehydrated_count += 1
        
    if rehydrated_count > 0:
        print(f"[DATABASE RECOVERY] Rehydrated {rehydrated_count} metric points into sliding memory caches & Holt's/network trackers.", flush=True)

def write_anomaly_alert(timestamp: float, container: str, metric: str, status: str, severity: str, z_val: float, ttf_val: float, slope_val: float, message: str):
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("""
            INSERT INTO anomaly_alerts (timestamp, container, metric, status, severity, z_score, time_to_failure, slope, message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
        """, (timestamp, container, metric, status, severity, z_val, ttf_val, slope_val, message))
        conn.commit()
        conn.close()
    except Exception as db_err:
        print(f"Database error writing alert log: {str(db_err)}", flush=True)

def write_telemetry_metrics(timestamp: float, processed_inputs: list, evaluated_anomalies: dict):
    if not processed_inputs:
        return
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        cursor = conn.cursor()
        
        # Insert telemetry points
        insert_data = [
            (timestamp, c, m, v, evaluated_anomalies.get((c, m), 0), run_id)
            for c, m, v, run_id in processed_inputs
        ]
        cursor.executemany("""
            INSERT INTO container_telemetry (timestamp, container, metric, value, is_anomalous, run_id) 
            VALUES (?, ?, ?, ?, ?, ?);
        """, insert_data)
        
        # Prune metrics older than 8 days (691,200 seconds)
        retention_cutoff = timestamp - 691200
        cursor.execute("DELETE FROM container_telemetry WHERE timestamp < ?;", (retention_cutoff,))
        
        conn.commit()
        conn.close()
    except Exception as db_err:
        print(f"Database error writing telemetry metrics: {str(db_err)}", flush=True)

def save_discovered_asset(name: str, active: int, type_str: str, metrics: list):
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        # Insert or update
        metrics_str = ",".join(metrics)
        conn.execute("""
            INSERT INTO discovered_assets (name, active, type, metrics)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(name) DO UPDATE SET metrics=excluded.metrics;
        """, (name, active, type_str, metrics_str))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Error saving discovered asset: {str(e)}", flush=True)

def update_asset_active_status(name: str, active: int):
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("""
            UPDATE discovered_assets SET active=? WHERE name=?;
        """, (active, name))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Error updating asset status: {str(e)}", flush=True)

def load_discovered_assets() -> dict:
    assets = {}
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS discovered_assets (
                name TEXT PRIMARY KEY,
                active INTEGER DEFAULT 0,
                type TEXT,
                metrics TEXT
            );
        """)
        cursor = conn.cursor()
        cursor.execute("SELECT name, active, type, metrics FROM discovered_assets;")
        rows = cursor.fetchall()
        for row in rows:
            name, active, type_str, metrics_str = row
            metrics_list = metrics_str.split(",") if metrics_str else []
            assets[name] = {
                "name": name,
                "active": bool(active),
                "type": type_str,
                "metrics": set(metrics_list)
            }
        conn.close()
    except Exception as e:
        print(f"Error loading discovered assets: {str(e)}", flush=True)
    return assets

def write_audit_log(action_type: str, details: str):
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("""
            INSERT INTO user_audit_logs (timestamp, action_type, details)
            VALUES (?, ?, ?);
        """, (time.time(), action_type, details))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Database error writing audit log: {str(e)}", flush=True)

def get_audit_logs():
    try:
        conn = sqlite3.connect(config.DB_FILE)
        cursor = conn.cursor()
        cursor.execute("SELECT timestamp, action_type, details FROM user_audit_logs ORDER BY timestamp DESC;")
        rows = cursor.fetchall()
        conn.close()
        return [{"timestamp": r[0], "action_type": r[1], "details": r[2]} for r in rows]
    except Exception as e:
        print(f"Database error fetching audit logs: {str(e)}", flush=True)
        return []

def resolve_anomaly_alert(container: str, metric: str):
    from core import state
    try:
        conn = sqlite3.connect(config.DB_FILE)
        conn.execute("""
            UPDATE anomaly_alerts 
            SET resolved = 1 
            WHERE container = ? AND metric = ? AND resolved = 0;
        """, (container, metric))
        conn.commit()
        conn.close()

        # Update in-memory telemetry cache representation to clear alert status
        if container in state.metrics_cache and metric in state.metrics_cache[container]:
            m_state = state.metrics_cache[container][metric]
            m_state["anomaly_status"] = "HEALTHY"
            # Clear out prediction warnings
            if container in state.oom_predictions:
                state.oom_predictions.pop(container, None)
    except Exception as e:
        print(f"Database error resolving alert: {str(e)}", flush=True)

def get_alert_history(container: str, metric: str):
    try:
        conn = sqlite3.connect(config.DB_FILE)
        cursor = conn.cursor()
        cursor.execute("""
            SELECT timestamp, status, severity, message 
            FROM anomaly_alerts 
            WHERE container = ? AND metric = ?
            ORDER BY timestamp DESC LIMIT 20;
        """, (container, metric))
        rows = cursor.fetchall()
        conn.close()
        return [{"timestamp": r[0], "status": r[1], "severity": r[2], "message": r[3]} for r in rows]
    except Exception as e:
        print(f"Database error fetching alert history: {str(e)}", flush=True)
        return []
