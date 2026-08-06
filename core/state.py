from typing import List, Dict, Tuple
from fastapi import WebSocket
from collections import deque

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

# Discovered assets repository: { asset_name: {"name": str, "active": bool, "type": str, "metrics": set} }
discovered_assets: Dict[str, dict] = {}

# Global in-memory cache to store the latest values of each metric per container.
metrics_cache: Dict[str, Dict[str, dict]] = {}

# Layout: { container_id: (previous_cpu_total, previous_system_total) }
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

# Global Kafka Producer placeholder
producer = None

# Fallback queue when Kafka broker is offline (initialized at startup)
fallback_queue = None
