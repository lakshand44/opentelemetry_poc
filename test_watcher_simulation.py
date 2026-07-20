import time
import math
import datetime
from collections import deque
from typing import List, Dict, Tuple

# Mock Globals to replicate watcher_agent.py structures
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

# State Trackers
holt_states: Dict[Tuple[str, str], dict] = {}
metrics_history: Dict[Tuple[str, str], deque] = {}
alert_counters: Dict[Tuple[str, str], int] = {}
pending_decay_counters: Dict[Tuple[str, str], int] = {}
alert_states: Dict[Tuple[str, str], str] = {}
network_history: Dict[Tuple[str, str], Tuple[float, float]] = {}
extreme_ticks_counters: Dict[Tuple[str, str], int] = {}
mock_database: List[Tuple[float, str, str, float, int, str]] = []

def reset_mock_state():
    global holt_states, metrics_history, alert_counters, pending_decay_counters, alert_states, network_history, extreme_ticks_counters, mock_database
    holt_states = {}
    metrics_history = {}
    alert_counters = {}
    pending_decay_counters = {}
    alert_states = {}
    network_history = {}
    extreme_ticks_counters = {}
    mock_database = []

# Mock configurations for simulation testing
HOLT_ALPHA = 0.5
HOLT_BETA = 0.5
MONOTONICITY_WINDOW_SIZE = 3
MONOTONICITY_LOOKBACK_OFFSET = 4
PLATEAU_NOISE_THRESHOLD_FRACTION = 0.001
PENDING_DECAY_TIMEOUT_TICKS = 15
PLATEAU_SUPPRESSION_MAX_LEVEL = 0.90
MIN_TOD_SAMPLES = 100
Z_SCORE_EXTREME_THRESHOLD = 5.0

MONOTONICITY_CLAMP_FRACTION = 1e-6
SHARP_DROP_THRESHOLD_FRACTION = 0.05

def get_time_of_day_context_mock(container: str, metric: str, current_time: float, run_id: str) -> Tuple[float, float]:
    import datetime
    now_dt = datetime.datetime.fromtimestamp(current_time, datetime.timezone.utc)
    slot = (now_dt.hour * 60 + now_dt.minute) // 30
    
    today_midnight_ts = datetime.datetime(now_dt.year, now_dt.month, now_dt.day, tzinfo=datetime.timezone.utc).timestamp()
    slot_start = today_midnight_ts + slot * 1800
    slot_end = slot_start + 1800
    
    N_DAYS = 7
    one_day = 24 * 60 * 60
    ranges = []
    for d in range(1, N_DAYS + 1):
        start_d = slot_start - d * one_day
        end_d = slot_end - d * one_day
        ranges.append((start_d, end_d))
        
    matched_values = []
    for row in mock_database:
        ts, c, m, v, is_anom, rid = row
        if c == container and m == metric and rid == run_id and is_anom == 0:
            for start, end in ranges:
                if start <= ts < end:
                    matched_values.append(v)
                    break
                    
    if len(matched_values) >= MIN_TOD_SAMPLES:
        n = len(matched_values)
        mu = sum(matched_values) / n
        variance = sum((x - mu) ** 2 for x in matched_values) / n
        sigma = math.sqrt(variance)
        return mu, sigma
    else:
        if "cpu.utilization" in metric:
            return 20.0, 10.0
        elif "dropped" in metric:
            return 0.0, 1.0
        elif "bytes" in metric:
            return 100000.0, 50000.0
        else:
            return 0.0, 1.0

def update_holt_trend_mock(container: str, metric: str, value: float, limit: float = 100.0) -> Tuple[float, float]:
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
    
    # Ensure they do not overlap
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


def run_telemetry_tick(
    container: str,
    metric: str,
    value: float,
    now_ts: float,
    limit: float = 100.0,
    mu_long: float = None,
    sigma_long: float = None,
    run_id: str = "run_default"
) -> Tuple[str, dict]:
    """Runs a single tick through the parsed alerting pipelines."""
    history_key = (container, metric)
    if history_key not in metrics_history:
        metrics_history[history_key] = deque(maxlen=60)
        
    metrics_history[history_key].appendleft((now_ts, value))
    
    is_anomalous = False
    z_score_val = None
    time_to_failure_val = None
    slope_val = None
    absolute_breached = False
    
    # Engine A (Memory)
    if metric in ENGINE_A_METRICS:
        L_t, T_t = update_holt_trend_mock(container, metric, value, limit)
        slope_val = T_t
        
        if T_t > 0.0:
            time_to_failure_val = (limit - L_t) / T_t
            time_to_failure_val = max(0.0, time_to_failure_val)
        else:
            time_to_failure_val = float('inf')
            
        is_anomalous = (L_t >= 0.90 * limit) or (time_to_failure_val < 900.0)
        
    # Engine B (Volatile)
    elif metric in ENGINE_B_METRICS:
        if mu_long is None or sigma_long is None:
            mu_calc, sigma_calc = get_time_of_day_context_mock(container, metric, now_ts, run_id)
            if mu_long is None:
                mu_long = mu_calc
            if sigma_long is None:
                sigma_long = sigma_calc

        # Dynamic Noise Floors
        if "bytes" in metric and sigma_long < 100000.0:
            sigma_long = 100000.0
        elif "utilization" in metric and sigma_long < 5.0:
            sigma_long = 5.0
        elif "dropped" in metric and sigma_long < 5.0:
            sigma_long = 5.0
            
        z_score_val = (value - mu_long) / (sigma_long + 0.0001)
        
        # Dual-Signal Absolute Saturation checks
        if metric == "container.cpu.utilization":
            if value >= 85.0:
                absolute_breached = True
        elif metric in ("container.network.io.usage.rx_bytes", "container.network.io.usage.tx_bytes"):
            rate = 0.0
            if history_key in network_history:
                prev_val, prev_ts = network_history[history_key]
                delta_val = value - prev_val
                delta_t = now_ts - prev_ts
                if delta_t > 0.0:
                    rate = max(0.0, delta_val / delta_t)
            network_history[history_key] = (value, now_ts)
            
            network_capacity_limit = 100.0 * 1024.0 * 1024.0
            capacity_util = rate / network_capacity_limit
            if capacity_util >= 0.90:
                absolute_breached = True
                
        is_anomalous = (z_score_val > 3.0) or absolute_breached

    # Engine C validation tick counters
    required_ticks = 3
    if metric in ENGINE_A_METRICS:
        state = holt_states.get(history_key)
        L_t = state["level"] if state else value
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
        rate = 0.0
        if history_key in network_history:
            prev_val, prev_ts = network_history[history_key]
            delta_val = value - prev_val
            delta_t = now_ts - prev_ts
            if delta_t > 0.0:
                rate = max(0.0, delta_val / delta_t)
        network_capacity_limit = 100.0 * 1024.0 * 1024.0
        capacity_util = rate / network_capacity_limit
        if capacity_util >= 0.90:
            required_ticks = 2
        else:
            required_ticks = 3

    previous_status = alert_states.get(history_key, "HEALTHY")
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
            
            # Step-Plateau Suppressor with ceiling limit and timeout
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
        
    alert_states[history_key] = status
    mock_database.append((now_ts, container, metric, value, 1 if is_anomalous else 0, run_id))
    
    return status, {
        "is_anomalous": is_anomalous,
        "slope": slope_val,
        "z_score": z_score_val,
        "time_to_failure": time_to_failure_val,
        "required_ticks": required_ticks,
        "counter": alert_counters.get(history_key, 0)
    }

def print_table_header():
    print(f"{'Tick':<6} | {'Value':<12} | {'Base/Mean':<12} | {'Trend/StdDev':<14} | {'TTF/Z-Score':<15} | {'State Status':<15}")
    print("-" * 88)

# --- SCENARIOS EXECUTION ---

def test_scenario_1():
    print("\n" + "="*80)
    print("SCENARIO 1: The Memory Step-Function Plateau (Gap 1 Loophole Validation)")
    print("="*80)
    reset_mock_state()
    
    # Limit = 100.0. Anomaly triggers if TTF < 900.
    # Ticks 1-10: 20.0
    # Tick 11: 75.0 (Huge jump)
    # Ticks 12-60: 75.0 (Plateau)
    limit = 100.0
    container = "s1-service"
    metric = "container.memory.usage.total"
    
    print_table_header()
    
    pending_decay_hit = False
    critical_alert_hit = False
    
    start_ts = time.time()
    for tick in range(1, 61):
        if tick <= 10:
            val = 20.0
        elif tick == 11:
            val = 75.0
        else:
            val = 75.0
            
        now_ts = start_ts + tick
        status, stats = run_telemetry_tick(container, metric, val, now_ts, limit=limit)
        
        # Format metrics details for display
        base_str = f"{holt_states.get((container, metric), {}).get('level', 0.0):.2f}"
        trend_str = f"{stats['slope']:.4f}" if stats['slope'] is not None else "N/A"
        ttf_str = f"{stats['time_to_failure']:.1f}s" if (stats['time_to_failure'] is not None and stats['time_to_failure'] != float('inf')) else "Stable"
        
        if status == "PENDING_DECAY":
            pending_decay_hit = True
        if status == "CRITICAL_ALERT":
            critical_alert_hit = True
            
        if tick in [10, 11, 12, 13, 14, 15, 30, 60]:
            print(f"{tick:<6} | {val:<12.2f} | {base_str:<12} | {trend_str:<14} | {ttf_str:<15} | {status:<15}")
            
    print("-" * 88)
    print(f"Verification Check: PENDING_DECAY hit? {pending_decay_hit} (Expected: True)")
    print(f"Verification Check: CRITICAL_ALERT hit? {critical_alert_hit} (Expected: False)")
    assert pending_decay_hit, "Error: Engine C failed to trap overshoot in PENDING_DECAY state!"
    assert not critical_alert_hit, "Error: False CRITICAL_ALERT was triggered on a flat step-function plateau!"
    print("✅ Scenario 1 Passed Successfully!")

def test_scenario_2():
    print("\n" + "="*80)
    print("SCENARIO 2: Slower Deceleration Memory Creep (Gap 2 Loophole Validation)")
    print("="*80)
    reset_mock_state()
    
    # Limit = 56.0. 90% Limit = 50.4.
    # Ticks 1-15: sprint 10.0 -> 50.0 (increment of 40/14 = 2.857 per tick)
    # Ticks 16-60: crawl 50.0 -> 55.0 (increment of 5/45 = 0.111 per tick)
    limit = 56.0
    container = "s2-service"
    metric = "container.memory.usage.total"
    
    print_table_header()
    
    critical_alert_triggered = False
    start_ts = time.time()
    
    for tick in range(1, 61):
        if tick <= 15:
            val = 10.0 + (tick - 1) * (40.0 / 14.0)
        else:
            val = 50.0 + (tick - 15) * (5.0 / 45.0)
            
        now_ts = start_ts + tick
        status, stats = run_telemetry_tick(container, metric, val, now_ts, limit=limit)
        
        base_str = f"{holt_states.get((container, metric), {}).get('level', 0.0):.2f}"
        trend_str = f"{stats['slope']:.4f}" if stats['slope'] is not None else "N/A"
        ttf_str = f"{stats['time_to_failure']:.1f}s" if (stats['time_to_failure'] is not None and stats['time_to_failure'] != float('inf')) else "Stable"
        
        if status == "CRITICAL_ALERT":
            critical_alert_triggered = True
            
        if tick in [14, 15, 16, 17, 18, 30, 45, 60]:
            print(f"{tick:<6} | {val:<12.2f} | {base_str:<12} | {trend_str:<14} | {ttf_str:<15} | {status:<15}")
            
    print("-" * 88)
    print(f"Verification Check: CRITICAL_ALERT triggered? {critical_alert_triggered} (Expected: True on final ticks)")
    assert critical_alert_triggered, "Error: Grinding memory crawl failed to elevate to critical state!"
    print("✅ Scenario 2 Passed Successfully!")

def test_scenario_3():
    print("\n" + "="*80)
    print("SCENARIO 3: CPU Sustained Load Anomaly & Slow Creep (Engine B Validation)")
    print("="*80)
    reset_mock_state()
    
    # Ticks 1-20: creep 40.0% -> 65.0% (+1.25% per second)
    # Ticks 21-60: locks at 88.0%
    # Expectation: mu_long = 40.0, sigma_long = 5.0.
    mu_long = 40.0
    sigma_long = 5.0
    container = "s3-service"
    metric = "container.cpu.utilization"
    
    print_table_header()
    
    ticks_21_to_60_anomalous = True
    critical_hit_at = None
    
    start_ts = time.time()
    for tick in range(1, 61):
        if tick <= 20:
            val = 40.0 + (tick - 1) * 1.25
        else:
            val = 88.0
            
        now_ts = start_ts + tick
        status, stats = run_telemetry_tick(container, metric, val, now_ts, mu_long=mu_long, sigma_long=sigma_long)
        
        base_str = f"{mu_long:.2f}"
        trend_str = f"{sigma_long:.2f}"
        z_str = f"{stats['z_score']:+.2f} Z" if stats['z_score'] is not None else "N/A"
        
        if tick >= 21:
            if status != "CRITICAL_ALERT" and tick >= 23: # ticks 21, 22 are pending validation
                ticks_21_to_60_anomalous = False
            if status == "CRITICAL_ALERT" and critical_hit_at is None:
                critical_hit_at = tick
                
        if (10 <= tick <= 24) or tick in [40, 60]:
            print(f"{tick:<6} | {val:<12.2f} | {base_str:<12} | {trend_str:<14} | {z_str:<15} | {status:<15}")
            
    print("-" * 88)
    print(f"Verification Check: CRITICAL_ALERT triggered at tick {critical_hit_at}? (Expected: Tick 21)")
    print(f"Verification Check: Sustained critical alert until final tick? {ticks_21_to_60_anomalous} (Expected: True)")
    assert critical_hit_at == 21, f"Error: Critical alert triggered at tick {critical_hit_at} instead of Tick 21!"
    assert ticks_21_to_60_anomalous, "Error: Engine B baseline drift poisoned the alert!"
    print("✅ Scenario 3 Passed Successfully!")

def test_scenario_4():
    print("\n" + "="*80)
    print("SCENARIO 4: Network Transient Outlier Shunt (Anti-Flicker Validation)")
    print("="*80)
    reset_mock_state()
    
    # Ticks 1-29: background network noise 10.0 -> 12.0
    # Tick 30: 95,000,000 bytes (95% utilization of 100MB/s line)
    # Ticks 31-60: drops back to 10.0 -> 12.0
    mu_long = 10.0
    sigma_long = 2.0
    container = "s4-service"
    metric = "container.network.io.usage.rx_bytes"
    
    print_table_header()
    
    pending_hit = False
    critical_never_hit = True
    recovered_immediately = False
    
    start_ts = time.time()
    for tick in range(1, 61):
        if tick == 30:
            val = 95000000.0
        else:
            val = 10.0 + (tick % 3)
            
        now_ts = start_ts + tick
        status, stats = run_telemetry_tick(container, metric, val, now_ts, mu_long=mu_long, sigma_long=sigma_long)
        
        base_str = f"{mu_long:.2f}"
        trend_str = f"{sigma_long:.2f}"
        z_str = f"{stats['z_score']:+.2f} Z" if stats['z_score'] is not None else "N/A"
        
        if tick == 30:
            if status == "PENDING_ANOMALY":
                pending_hit = True
        if status == "CRITICAL_ALERT":
            critical_never_hit = False
        if tick == 31:
            if status == "HEALTHY":
                recovered_immediately = True
                
        if tick in [28, 29, 30, 31, 32, 40, 60]:
            print(f"{tick:<6} | {val:<12.2f} | {base_str:<12} | {trend_str:<14} | {z_str:<15} | {status:<15}")
            
    print("-" * 88)
    print(f"Verification Check: PENDING_ANOMALY at Tick 30? {pending_hit} (Expected: True)")
    print(f"Verification Check: CRITICAL_ALERT avoided? {critical_never_hit} (Expected: True)")
    print(f"Verification Check: Recovered to healthy at Tick 31? {recovered_immediately} (Expected: True)")
    
    assert pending_hit, "Error: Validation gate failed to register transient spike as PENDING!"
    assert critical_never_hit, "Error: Validation gate flickered to CRITICAL_ALERT on a single-second transient spike!"
    assert recovered_immediately, "Error: Anomaly status failed to self-clean back to HEALTHY immediately after spike ended!"
    print("✅ Scenario 4 Passed Successfully!")

def test_monotonicity_clamp_cases():
    print("\n" + "="*80)
    print("SCENARIO 5: Rolling-Window Monotonicity Clamp Unit Tests")
    print("="*80)
    
    container = "mono-test-container"
    metric = "container.memory.usage.total"
    key = (container, metric)
    
    # -------------------------------------------------------------------------
    # Case 1: Insufficient history (should skip gracefully, no crash)
    # -------------------------------------------------------------------------
    reset_mock_state()
    # Required samples = window_size + lookback_offset = 3 + 4 = 7. Let's provide 6.
    for i in range(5):
        if key not in metrics_history:
            metrics_history[key] = deque(maxlen=60)
        metrics_history[key].appendleft((time.time() + i, 20.0 + i))
        
    holt_states[key] = {
        "level": 24.0,
        "trend": -1.0,
        "last_trend": -1.0
    }
    # Append the 6th point
    metrics_history[key].appendleft((time.time() + 5, 25.0))
    L_t, T_t = update_holt_trend_mock(container, metric, 25.0)
    
    # The trend should NOT be clamped to 0.01 (it should stay negative because of insufficient history)
    assert T_t < 0.0, f"Error: Monotonicity clamp engaged with insufficient history! T_t={T_t}"
    print("✅ Case 1: Insufficient history skipped successfully.")
    
    # -------------------------------------------------------------------------
    # Case 2: Monotonic leak with single-sample noise (clamp should engage)
    # -------------------------------------------------------------------------
    # We want a general upward trend, but with single-point noise.
    # index 6 (t-6): 20.0
    # index 5 (t-5): 21.0
    # index 4 (t-4): 25.0 (Noisy spike!) -> mean = 22.0
    # index 3 (t-3): 23.0
    # index 2 (t-2): 24.0
    # index 1 (t-1): 24.5
    # index 0 (t): 24.8 -> mean = 24.433
    # Here, avg_now (24.433) >= avg_prev (22.0) is True.
    # But in the old single-point logic: value (24.8) >= raw_t-4 (25.0) is False.
    # Thus, the old logic would fail to clamp, but the new rolling window logic clamps!
    reset_mock_state()
    history_vals = [24.5, 24.0, 23.0, 25.0, 21.0, 20.0]
    metrics_history[key] = deque(maxlen=60)
    for v in reversed(history_vals):
        metrics_history[key].appendleft((time.time(), v))
        
    holt_states[key] = {
        "level": 24.5,
        "trend": -0.5,
        "last_trend": -0.5
    }
    metrics_history[key].appendleft((time.time(), 24.8))
    L_t, T_t = update_holt_trend_mock(container, metric, 24.8)
    
    assert math.isclose(T_t, 0.0001), f"Error: Monotonicity clamp failed to engage under single-sample noise! T_t={T_t}"
    print("✅ Case 2: Monotonic leak with noise clamp engaged successfully.")
    
    # -------------------------------------------------------------------------
    # Case 3: Flat/stable series with a single-sample blip (clamp should NOT engage)
    # -------------------------------------------------------------------------
    reset_mock_state()
    history_vals = [19.1, 19.2, 20.0, 19.0, 20.0, 20.0]
    metrics_history[key] = deque(maxlen=60)
    for v in reversed(history_vals):
        metrics_history[key].appendleft((time.time(), v))
        
    holt_states[key] = {
        "level": 19.5,
        "trend": -0.2,
        "last_trend": -0.2
    }
    metrics_history[key].appendleft((time.time(), 19.3))
    L_t, T_t = update_holt_trend_mock(container, metric, 19.3)
    
    assert T_t < 0.0, f"Error: Monotonicity clamp falsely engaged on flat series with single-sample noise! T_t={T_t}"
    print("✅ Case 3: Flat series with noise skipped clamp successfully.")
    
    # -------------------------------------------------------------------------
    # Case 4: Genuine sharp GC-drop-then-leak scenario (clamp should engage once leak resumes)
    # -------------------------------------------------------------------------
    reset_mock_state()
    
    gc_series = [
        40.0, 40.0, 40.0, 40.0, 40.0,  # 1-5: stable
        20.0,                          # 6: GC drop
        20.5, 21.0, 21.5, 22.0, 22.5, 23.0 # 7-12: leak resuming
    ]
    
    print("Simulating GC-drop-then-leak sequence:")
    for tick, val in enumerate(gc_series, 1):
        now_ts = time.time() + tick
        status, stats = run_telemetry_tick(container, metric, val, now_ts, limit=100.0)
        state = holt_states[key]
        is_drop = state.get("ticks_since_drop") == 0
        tsd = state.get("ticks_since_drop", 99)
        print(f"  Tick {tick:<2} | Val: {val:<4.1f} | Smoothed Level: {state['level']:.2f} | Trend: {state['trend']:.4f} | TSD: {tsd} | DropReset: {is_drop} | Status: {status}")
        
    final_trend = holt_states[key]["trend"]
    assert final_trend >= 0.0001, f"Error: Trend failed to recover or clamp after GC drop and leak! trend={final_trend}"
    print("✅ Case 4: GC drop then leak recovery clamp verified successfully.")

def test_scenario_6():
    print("\n" + "="*80)
    print("SCENARIO 6: Container Restart/Redeploy Run_ID Isolation")
    print("="*80)
    reset_mock_state()
    container = "k6-runner"
    metric = "container.cpu.utilization"
    
    # 1. Seed historical ToD slot data (100 samples) under run_old (old baseline = 20%)
    now_ts = time.time()
    one_day = 24 * 60 * 60
    
    # Align to slot start yesterday to prevent boundary leakage
    now_dt = datetime.datetime.fromtimestamp(now_ts, datetime.timezone.utc)
    slot = (now_dt.hour * 60 + now_dt.minute) // 30
    today_midnight_ts = datetime.datetime(now_dt.year, now_dt.month, now_dt.day, tzinfo=datetime.timezone.utc).timestamp()
    slot_start_yesterday = today_midnight_ts + slot * 1800 - one_day
    
    for i in range(105):
        # We append directly to mock_database simulating past runs
        mock_database.append((slot_start_yesterday + 10 + i, container, metric, 20.0, 0, "run_old"))
        
    # 2. Run new ticks under run_new (redeploy) with value = 40% CPU
    # It should fall back to cold-start defaults (mu=20%, sigma=10%) and evaluate to HEALTHY
    status, stats = run_telemetry_tick(container, metric, 40.0, now_ts, run_id="run_new")
    print(f"New redeploy session tick status: {status} | Z-Score: {stats['z_score']}")
    assert status == "HEALTHY", f"Expected HEALTHY under redeploy fallback, got {status}"
    
    # 3. Double-check that if we query run_old, it would have been anomalous
    status_old, stats_old = run_telemetry_tick(container, metric, 40.0, now_ts, run_id="run_old")
    print(f"Same tick under old run baseline: {status_old} | Z-Score: {stats_old['z_score']}")
    assert stats_old['z_score'] >= 3.0, f"Expected anomalous Z-score under old run baseline, got {stats_old['z_score']}"
    print("✅ Scenario 6 Passed Successfully!")

def test_scenario_7():
    print("\n" + "="*80)
    print("SCENARIO 7: Multi-Day Persistent Incident (is_anomalous Exclusion)")
    print("="*80)
    reset_mock_state()
    container = "postgres"
    metric = "container.cpu.utilization"
    now_ts = time.time()
    one_day = 24 * 60 * 60
    now_dt = datetime.datetime.fromtimestamp(now_ts, datetime.timezone.utc)
    slot = (now_dt.hour * 60 + now_dt.minute) // 30
    today_midnight_ts = datetime.datetime(now_dt.year, now_dt.month, now_dt.day, tzinfo=datetime.timezone.utc).timestamp()
    slot_start_yesterday = today_midnight_ts + slot * 1800 - one_day
    slot_start_two_days_ago = today_midnight_ts + slot * 1800 - 2 * one_day
    
    # Seed 100 healthy baseline samples at 10% CPU from 2 days ago
    for i in range(105):
        mock_database.append((slot_start_two_days_ago + 10 + i, container, metric, 10.0, 0, "run_default"))
        
    # Seed 100 anomalous samples at 60% CPU from yesterday (tagged as anomalous)
    for i in range(105):
        mock_database.append((slot_start_yesterday + 10 + i, container, metric, 60.0, 1, "run_default"))
        
    # Run tick on Day 3 at 60% CPU. Since anomalous rows from yesterday are excluded,
    # the baseline stays at mu=10%, sigma=5% (floored). The current value remains anomalous.
    status, stats = run_telemetry_tick(container, metric, 60.0, now_ts, run_id="run_default")
    print(f"Ongoing incident Day 2 status: {status} | Z-Score: {stats['z_score']}")
    
    assert stats['z_score'] >= 3.0, f"Expected persistent Z-score anomaly, got {stats['z_score']}"
    print("✅ Scenario 7 Passed Successfully!")

def test_scenario_8():
    print("\n" + "="*80)
    print("SCENARIO 8: Noisy Borderline Z-Score Escalation (2-Tick Extreme Confirmation)")
    print("="*80)
    reset_mock_state()
    container = "postgres"
    metric = "container.cpu.utilization"
    now_ts = time.time()
    
    # Tick 1: Z = 3.2 (anomalous, but not extreme) -> required_ticks = 10
    status, stats = run_telemetry_tick(container, metric, 36.0, now_ts, mu_long=20.0, sigma_long=5.0)
    print(f"Tick 1: Z={stats['z_score']:.1f} | status={status} | counter={stats['counter']}")
    assert status == "PENDING_ANOMALY"
    
    # Tick 2: Z = 3.3 -> required_ticks = 10
    status, stats = run_telemetry_tick(container, metric, 36.5, now_ts + 2, mu_long=20.0, sigma_long=5.0)
    print(f"Tick 2: Z={stats['z_score']:.1f} | status={status} | counter={stats['counter']}")
    assert status == "PENDING_ANOMALY"
    
    # Tick 3: Single noise spike Z = 5.4. It is the 1st extreme tick. required_ticks remains 10.
    # Counter increments to 3. Since 3 < 10, status should NOT promote to CRITICAL_ALERT.
    status, stats = run_telemetry_tick(container, metric, 47.0, now_ts + 4, mu_long=20.0, sigma_long=5.0)
    print(f"Tick 3: Z={stats['z_score']:.1f} | status={status} | counter={stats['counter']}")
    assert status == "PENDING_ANOMALY", f"Expected PENDING_ANOMALY on single spike, got {status}"
    
    # Tick 4: Second consecutive noise spike Z = 5.4 -> required_ticks scales to 3.
    # Counter is 4 >= 3 -> status promotes to CRITICAL_ALERT.
    status, stats = run_telemetry_tick(container, metric, 47.0, now_ts + 6, mu_long=20.0, sigma_long=5.0)
    print(f"Tick 4: Z={stats['z_score']:.1f} | status={status} | counter={stats['counter']}")
    assert status == "CRITICAL_ALERT", f"Expected CRITICAL_ALERT on consecutive spikes, got {status}"
    print("✅ Scenario 8 Passed Successfully!")

def test_scenario_9():
    print("\n" + "="*80)
    print("SCENARIO 9: Concurrent Multi-Metric Alert on One Container")
    print("="*80)
    reset_mock_state()
    container = "k6-runner"
    now_ts = time.time()
    
    # Trigger critical alert on memory percent (Engine A)
    # limit = 100, L_t goes to 95%
    status_mem, stats_mem = run_telemetry_tick(container, "container.memory.percent", 95.0, now_ts, limit=100.0)
    print(f"Memory Metric status: {status_mem}")
    assert status_mem == "CRITICAL_ALERT"
    
    # Trigger critical alert on CPU (Engine B) on the same container
    # value = 88% (absolute limit breach, needs 3 ticks to alert)
    for i in range(3):
        status_cpu, stats_cpu = run_telemetry_tick(container, "container.cpu.utilization", 88.0, now_ts + i * 2)
    print(f"CPU Metric status: {status_cpu}")
    assert status_cpu == "CRITICAL_ALERT"
    
    # Confirm both alerts are stored in the state dictionary independently
    assert alert_states[(container, "container.memory.percent")] == "CRITICAL_ALERT"
    assert alert_states[(container, "container.cpu.utilization")] == "CRITICAL_ALERT"
    print("✅ Scenario 9 Passed Successfully!")

def test_scenario_10():
    print("\n" + "="*80)
    print("SCENARIO 10: Cold-Start / Insufficient-History Fallback")
    print("="*80)
    reset_mock_state()
    container = "brand-new-service"
    metric = "container.cpu.utilization"
    now_ts = time.time()
    
    # 0 historical database rows -> should fall back to cold-start defaults (mu=20%, sigma=10%)
    mu, sigma = get_time_of_day_context_mock(container, metric, now_ts, "run_new")
    print(f"Cold-start baseline: mu={mu} | sigma={sigma}")
    assert mu == 20.0 and sigma == 10.0, f"Expected fallback defaults, got mu={mu}, sigma={sigma}"
    print("✅ Scenario 10 Passed Successfully!")

if __name__ == "__main__":
    print("🧪 STARTING DETERMINISTIC AIOPS ALGORITHMIC ENGINE TESTS 🧪")
    test_scenario_1()
    test_scenario_2()
    test_scenario_3()
    test_scenario_4()
    test_monotonicity_clamp_cases()
    test_scenario_6()
    test_scenario_7()
    test_scenario_8()
    test_scenario_9()
    test_scenario_10()
    print("\n🎉 ALL DETERMINISTIC ALGORITHMIC ASSERTIONS PASSED TRIUMPHANTLY! 🎉")
