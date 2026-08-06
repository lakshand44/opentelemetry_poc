from typing import Tuple
import re
import config
from core import state

def update_holt_trend(container: str, metric: str, value: float, timestamp: float, limit: float) -> Tuple[float, float]:
    key = (container, metric)
    
    is_sharp_drop = False
    if key in state.metrics_history and len(state.metrics_history[key]) >= 3:
        curr_val = state.metrics_history[key][0][1]
        prev_val = state.metrics_history[key][1][1]
        prev2_val = state.metrics_history[key][2][1]
        if prev2_val - prev_val >= config.SHARP_DROP_THRESHOLD_FRACTION * limit and prev2_val - curr_val >= config.SHARP_DROP_THRESHOLD_FRACTION * limit:
            is_sharp_drop = True
            
    if key not in state.holt_states or is_sharp_drop:
        state.holt_states[key] = {
            "level": value,
            "trend": config.MONOTONICITY_CLAMP_FRACTION * limit if is_sharp_drop else 0.0,
            "last_trend": 0.0,
            "ticks_since_drop": 0 if is_sharp_drop else 99,
            "reset_anchor_val": value if is_sharp_drop else None
        }
        return value, config.MONOTONICITY_CLAMP_FRACTION * limit if is_sharp_drop else 0.0
    
    holt_state = state.holt_states[key]
    L_prev = holt_state["level"]
    T_prev = holt_state["trend"]
    ticks_since_drop = holt_state.get("ticks_since_drop", 99)
    reset_anchor_val = holt_state.get("reset_anchor_val")
    if reset_anchor_val is None:
        reset_anchor_val = value
    
    alpha = config.HOLT_ALPHA
    beta = config.HOLT_BETA
    L_t = alpha * value + (1.0 - alpha) * (L_prev + T_prev)
    T_t = beta * (L_t - L_prev) + (1.0 - beta) * T_prev
    
    # Monotonicity & Trend Sanity Filtering using windowed rolling averages
    N = config.MONOTONICITY_WINDOW_SIZE
    offset = config.MONOTONICITY_LOOKBACK_OFFSET
    
    # Ensure they do not overlap in time
    assert offset >= N, f"MONOTONICITY_LOOKBACK_OFFSET ({offset}) must be >= MONOTONICITY_WINDOW_SIZE ({N}) to prevent overlapping windows."
    
    # Seeding gate: replace pre-drop historical samples with the post-drop reset value
    if len(state.metrics_history[key]) >= offset + N:
        now_samples = []
        for i in range(N):
            if i >= ticks_since_drop:
                now_samples.append(reset_anchor_val)
            else:
                now_samples.append(state.metrics_history[key][i][1])
        avg_now = sum(now_samples) / N
        
        prev_samples = []
        for i in range(N):
            if (offset + i) >= ticks_since_drop:
                prev_samples.append(reset_anchor_val)
            else:
                prev_samples.append(state.metrics_history[key][offset + i][1])
        avg_prev = sum(prev_samples) / N
        
        if avg_now >= avg_prev and T_t < 0.0:
            T_t = config.MONOTONICITY_CLAMP_FRACTION * limit
            
    if ticks_since_drop < 7:
        holt_state["ticks_since_drop"] = ticks_since_drop + 1
            
    holt_state["level"] = L_t
    holt_state["last_trend"] = T_prev
    holt_state["trend"] = T_t
    return L_t, T_t

def normalize_and_classify_metric(metric_name: str, source: str = "otel") -> Tuple[str, str]:
    """
    Translates an incoming metric name using source-specific mappings.
    If not found, applies regex-based rules to classify and route the metric.
    """
    # 1. Try mapping using source mappings
    source_map = config.SOURCE_MAPPINGS.get(source, {})
    normalized_name = source_map.get(metric_name)
    
    if normalized_name:
        if normalized_name in config.ENGINE_A_METRICS:
            return normalized_name, "ENGINE_A"
        elif normalized_name in config.ENGINE_B_METRICS:
            return normalized_name, "ENGINE_B"
        else:
            config.ENGINE_B_METRICS.add(normalized_name)
            return normalized_name, "ENGINE_B"
            
    # 2. Try global/previous METRIC_TRANSLATION_MAP
    normalized_name = config.METRIC_TRANSLATION_MAP.get(metric_name, metric_name)
    if normalized_name in config.ENGINE_A_METRICS:
        return normalized_name, "ENGINE_A"
    elif normalized_name in config.ENGINE_B_METRICS:
        return normalized_name, "ENGINE_B"

    # 3. Regex Fallback Classifier
    name_lower = normalized_name.lower()
    
    # Engine A keywords
    if re.search(r"mem|memory|disk|restart|queue", name_lower):
        config.ENGINE_A_METRICS.add(normalized_name)
        print(f"[Auto-Classified] Metric: '{metric_name}' (normalized: '{normalized_name}') -> routed to Engine A", flush=True)
        return normalized_name, "ENGINE_A"
        
    # Engine B keywords
    elif re.search(r"cpu|utilization|latency|duration|response|error|failed", name_lower):
        config.ENGINE_B_METRICS.add(normalized_name)
        print(f"[Auto-Classified] Metric: '{metric_name}' (normalized: '{normalized_name}') -> routed to Engine B", flush=True)
        return normalized_name, "ENGINE_B"
        
    # Default fallback
    if normalized_name != "container.memory.usage.limit":
        config.ENGINE_B_METRICS.add(normalized_name)
        print(f"⚠️ [METRIC MAPPER WARNING] Metric '{metric_name}' (normalized: '{normalized_name}') is unrecognized. Defaulting to Engine B.", flush=True)
    return normalized_name, "ENGINE_B"

def is_health_availability_metric(metric_name: str) -> bool:
    """
    Checks if a metric name represents health, availability, or node/pod counts
    where a drop (Z-score < -3.0) would be anomalous.
    """
    name_lower = metric_name.lower()
    
    known_metrics = {
        "k8s.pod.count",
        "k8s.node.count",
        "aws.lambda.invocations",
        "apm.apdex_score",
    }
    
    if name_lower in known_metrics:
        return True
        
    keywords = ["availability", "healthy", "node_count", "pod_count", "health", "apdex"]
    for kw in keywords:
        if kw in name_lower:
            return True
            
    return False
