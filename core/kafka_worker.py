import time
import json
import math
import asyncio
from collections import deque
from typing import List, Dict, Tuple

import config
from core import state
from core.engines import normalize_and_classify_metric, update_holt_trend, is_health_availability_metric
from services.db_service import get_time_of_day_context, write_anomaly_alert, write_telemetry_metrics

def detect_asset_type(metric_name: str) -> str:
    name_lower = metric_name.lower()
    if "db" in name_lower or "dynamodb" in name_lower or "postgres" in name_lower or "sql" in name_lower:
        return "db"
    elif "network" in name_lower or "traffic" in name_lower or "rx_" in name_lower or "tx_" in name_lower:
        return "network"
    elif "cloud" in name_lower or "lambda" in name_lower or "sqs" in name_lower or "queue" in name_lower:
        return "cloud"
    elif "cpu" in name_lower or "mem" in name_lower or "disk" in name_lower or "blockio" in name_lower or "host" in name_lower or "system" in name_lower:
        return "infra"
    else:
        return "app"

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

async def init_kafka_producer():
    while True:
        try:
            from aiokafka import AIOKafkaProducer
            state.producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS)
            await state.producer.start()
            print(f"✅ Kafka Producer successfully connected to {config.KAFKA_BOOTSTRAP_SERVERS}", flush=True)
            break
        except Exception as e:
            print(f"⚠️ Kafka Producer failed to connect to {config.KAFKA_BOOTSTRAP_SERVERS}: {str(e)}. Retrying in 5 seconds...", flush=True)
            await asyncio.sleep(5)

async def kafka_consumer_worker():
    consumer = None
    while True:
        try:
            from aiokafka import AIOKafkaConsumer
            consumer = AIOKafkaConsumer(
                config.KAFKA_TOPIC,
                bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                group_id="watcher_agent_group"
            )
            await consumer.start()
            print(f"✅ Kafka Consumer successfully connected to {config.KAFKA_BOOTSTRAP_SERVERS} and subscribed to {config.KAFKA_TOPIC}", flush=True)
            break
        except Exception as e:
            print(f"⚠️ Kafka Consumer failed to connect to {config.KAFKA_BOOTSTRAP_SERVERS}: {str(e)}. Retrying in 5 seconds...", flush=True)
            await asyncio.sleep(5)
            
    try:
        async for msg in consumer:
            try:
                wrapped = json.loads(msg.value.decode("utf-8"))
                if isinstance(wrapped, dict) and "source" in wrapped and "payload" in wrapped:
                    source = wrapped["source"]
                    payload = wrapped["payload"]
                else:
                    source = "otel"
                    payload = wrapped
                await process_metrics_payload(payload, source)
            except Exception as e:
                print(f"Error processing message from Kafka: {str(e)}", flush=True)
    finally:
        await consumer.stop()

async def fallback_consumer_worker():
    print("ℹ️ In-Memory Fallback Consumer Worker initialized", flush=True)
    while True:
        try:
            if state.fallback_queue is None:
                state.fallback_queue = asyncio.Queue()
            wrapped = await state.fallback_queue.get()
            source = wrapped.get("source", "otel")
            payload = wrapped.get("payload", {})
            await process_metrics_payload(payload, source)
            state.fallback_queue.task_done()
        except Exception as e:
            print(f"Error in fallback consumer: {str(e)}", flush=True)
            await asyncio.sleep(1)

async def process_metrics_payload(payload: dict, source: str = "otel"):
    # Temporary dictionaries to hold current metrics from this JSON frame
    now_ts = time.time()
    current_cpu_totals = {}
    current_system_totals = {}
    
    # Track raw metric names
    raw_metric_names = {}
    
    # Store tuples of (container_name, metric_name, value) to process analytics on at the end of loop
    processed_inputs: List[Tuple[str, str, float, str]] = []

    if source == "otel":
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
                state.container_names[container_id] = container_name
                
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
                            state.container_names[cid] = container_name
                            
                        val = None
                        if "asDouble" in dp:
                            val = dp["asDouble"]
                        elif "asInt" in dp:
                            try:
                                val = int(dp["asInt"])
                            except (ValueError, TypeError):
                                val = dp["asInt"]
                                
                        if val is not None and cid:
                            name_to_use = state.container_names.get(cid, cid)
                            
                            try:
                                normalized_name, engine = normalize_and_classify_metric(metric_name, source)
                                raw_metric_names[(name_to_use, normalized_name)] = metric_name

                                # Dynamic memory usage limit capture
                                if normalized_name == "container.memory.usage.limit":
                                    state.memory_limits[name_to_use] = float(val)
                                    processed_inputs.append((name_to_use, normalized_name, float(val), cid))

                                # Capture raw CPU usages
                                elif normalized_name == "container.cpu.usage.total":
                                    current_cpu_totals[cid] = val
                                    time_nano_str = dp.get("timeUnixNano")
                                    if time_nano_str:
                                        current_system_totals[cid] = float(time_nano_str)
                                
                                # Process and map other metrics (e.g. memory, network, etc.)
                                elif normalized_name not in ("container.cpu.usage.total", "container.cpu.usage.system", "system.cpu.usage"):
                                    if normalized_name in (
                                        "container.network.io.usage.rx_bytes",
                                        "container.network.io.usage.tx_bytes",
                                        "container.network.io.usage.rx_dropped",
                                        "container.network.io.usage.tx_dropped",
                                        "container.blockio.io_service_bytes_recursive"
                                    ):
                                        history_key = (name_to_use, normalized_name)
                                        rate = 0.0
                                        if history_key in state.network_history:
                                            prev_val, prev_ts = state.network_history[history_key]
                                            delta_val = float(val) - prev_val
                                            delta_t = now_ts - prev_ts
                                            if delta_t > 0.0:
                                                rate = max(0.0, delta_val / delta_t)
                                        state.network_history[history_key] = (float(val), now_ts)
                                        processed_inputs.append((name_to_use, normalized_name, rate, cid))
                                    else:
                                        processed_inputs.append((name_to_use, normalized_name, float(val), cid))
                            except (ValueError, TypeError):
                                continue

    elif source == "datadog":
        series = payload.get("series", [])
        if not series and isinstance(payload, list):
            series = payload
            
        for s in series:
            metric_name = s.get("metric", "unknown")
            points = s.get("points", [])
            if not points:
                continue
            
            last_point = points[-1]
            val = None
            if isinstance(last_point, list) and len(last_point) >= 2:
                val = last_point[1]
            elif isinstance(last_point, (int, float)):
                val = last_point
            
            if val is None:
                continue
                
            tags = s.get("tags", [])
            container_name = "unknown"
            for tag in tags:
                if tag.startswith("service:") or tag.startswith("container_name:"):
                    container_name = tag.split(":", 1)[1]
                    break
            if container_name == "unknown":
                container_name = s.get("host") or "unknown"
                
            cid = container_name
            state.container_names[cid] = container_name
            
            try:
                normalized_name, engine = normalize_and_classify_metric(metric_name, source)
                raw_metric_names[(container_name, normalized_name)] = metric_name
                
                if normalized_name == "container.memory.usage.limit":
                    state.memory_limits[container_name] = float(val)
                    processed_inputs.append((container_name, normalized_name, float(val), cid))
                elif normalized_name == "container.cpu.usage.total":
                    current_cpu_totals[cid] = val
                    current_system_totals[cid] = now_ts * 1e9
                elif normalized_name not in ("container.cpu.usage.total", "container.cpu.usage.system", "system.cpu.usage"):
                    if normalized_name in (
                        "container.network.io.usage.rx_bytes",
                        "container.network.io.usage.tx_bytes",
                        "container.network.io.usage.rx_dropped",
                        "container.network.io.usage.tx_dropped",
                        "container.blockio.io_service_bytes_recursive"
                    ):
                        history_key = (container_name, normalized_name)
                        rate = 0.0
                        if history_key in state.network_history:
                            prev_val, prev_ts = state.network_history[history_key]
                            delta_val = float(val) - prev_val
                            delta_t = now_ts - prev_ts
                            if delta_t > 0.0:
                                rate = max(0.0, delta_val / delta_t)
                        state.network_history[history_key] = (float(val), now_ts)
                        processed_inputs.append((container_name, normalized_name, rate, cid))
                    else:
                        processed_inputs.append((container_name, normalized_name, float(val), cid))
            except (ValueError, TypeError):
                continue

    elif source == "newrelic":
        items = payload if isinstance(payload, list) else [payload]
        for item in items:
            metrics_list = item.get("metrics", [])
            for m_item in metrics_list:
                metric_name = m_item.get("name", "unknown")
                val = m_item.get("value")
                if val is None:
                    continue
                    
                attrs = m_item.get("attributes", {})
                container_name = attrs.get("service.name") or attrs.get("container.name") or "unknown"
                cid = container_name
                state.container_names[cid] = container_name
                
                try:
                    normalized_name, engine = normalize_and_classify_metric(metric_name, source)
                    raw_metric_names[(container_name, normalized_name)] = metric_name
                    
                    if normalized_name == "container.memory.usage.limit":
                        state.memory_limits[container_name] = float(val)
                        processed_inputs.append((container_name, normalized_name, float(val), cid))
                    elif normalized_name == "container.cpu.usage.total":
                        current_cpu_totals[cid] = val
                        current_system_totals[cid] = now_ts * 1e9
                    elif normalized_name not in ("container.cpu.usage.total", "container.cpu.usage.system", "system.cpu.usage"):
                        if normalized_name in (
                            "container.network.io.usage.rx_bytes",
                            "container.network.io.usage.tx_bytes",
                            "container.network.io.usage.rx_dropped",
                            "container.network.io.usage.tx_dropped",
                            "container.blockio.io_service_bytes_recursive"
                        ):
                            history_key = (container_name, normalized_name)
                            rate = 0.0
                            if history_key in state.network_history:
                                prev_val, prev_ts = state.network_history[history_key]
                                delta_val = float(val) - prev_val
                                delta_t = now_ts - prev_ts
                                if delta_t > 0.0:
                                    rate = max(0.0, delta_val / delta_t)
                            state.network_history[history_key] = (float(val), now_ts)
                            processed_inputs.append((container_name, normalized_name, rate, cid))
                        else:
                            processed_inputs.append((container_name, normalized_name, float(val), cid))
                except (ValueError, TypeError):
                    continue

    # CPU Delta Calculation & Push to deque
    for cid in current_cpu_totals:
        if cid in current_system_totals:
            curr_cpu = current_cpu_totals[cid]
            curr_sys = current_system_totals[cid]
            
            if cid in state.container_history:
                prev_cpu, prev_sys = state.container_history[cid]
                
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
                name_to_use = state.container_names.get(cid, cid)
                raw_cpu_name = raw_metric_names.get((name_to_use, "container.cpu.usage.total"), "aws.ec2.CPUUtilization")
                raw_metric_names[(name_to_use, "container.cpu.utilization")] = raw_cpu_name
                
                # Append computed CPU utilization value to processed inputs list
                processed_inputs.append((name_to_use, "container.cpu.utilization", realtime_cpu_percentage, cid))
            state.container_history[cid] = (curr_cpu, curr_sys)

    # Dynamic Asset Discovery registration
    from services.db_service import save_discovered_asset
    for container, metric, value, cid in processed_inputs:
        if container not in state.discovered_assets:
            asset_type = detect_asset_type(metric)
            state.discovered_assets[container] = {
                "name": container,
                "active": False,
                "type": asset_type,
                "metrics": {metric}
            }
            save_discovered_asset(container, 0, asset_type, [metric])
        else:
            asset_info = state.discovered_assets[container]
            if metric not in asset_info["metrics"]:
                asset_info["metrics"].add(metric)
                save_discovered_asset(container, 1 if asset_info["active"] else 0, asset_info["type"], list(asset_info["metrics"]))

    # Process sliding windows and execute analytical engines
    now_ts = time.time()
    evaluated_anomalies = {}
    for container, metric, value, cid in processed_inputs:
        history_key = (container, metric)
        
        # Check active status of the container/asset
        asset_active = False
        if container in state.discovered_assets:
            asset_active = state.discovered_assets[container]["active"]
            
        if not asset_active:
            evaluated_anomalies[history_key] = 0
            continue
            
        if history_key not in state.metrics_history:
            state.metrics_history[history_key] = deque(maxlen=60)
            
        # Append point to the front of deque
        state.metrics_history[history_key].appendleft((now_ts, value))
        
        is_anomalous = False
        z_score_val = None
        time_to_failure_val = None
        slope_val = None
        absolute_breached = False

        try:
            # Pathway 1: Memory Metrics (Engine A)
            if metric in config.ENGINE_A_METRICS:
                if metric == "container.memory.percent":
                    limit = 100.0
                else:
                    limit = state.memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
                
                L_t, T_t = update_holt_trend(container, metric, value, now_ts, limit)
                slope_val = T_t
                state.memory_slopes_tracker[history_key] = T_t
                
                # TTF Calculation
                if T_t > 0.0:
                    time_to_failure_val = (limit - L_t) / T_t
                    time_to_failure_val = max(0.0, time_to_failure_val)
                else:
                    time_to_failure_val = float('inf')
                
                state.oom_predictions[history_key] = time_to_failure_val
                
                # Layer B Memory Condition: (Level >= 90% Limit) OR (TTF < 900 seconds)
                is_anomalous = (L_t >= 0.90 * limit) or (time_to_failure_val < 900.0)

            # Pathway 2: Volatile Metrics (Engine B)
            elif metric in config.ENGINE_B_METRICS:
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
                state.z_scores_tracker[history_key] = z_score_val
                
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
                
                # Layer B Volatile Condition: Flag positive surges (Z-score > 3.0),
                # absolute breaches, or negative drops (Z-score < -3.0) for health/availability metrics.
                is_anomalous = (z_score_val > 3.0) or absolute_breached
                if z_score_val is not None and z_score_val < -3.0 and is_health_availability_metric(metric):
                    is_anomalous = True

            # Engine C Governor Logic
            # Layer A: Proximity-Based Adaptive Debouncing & Priority Mapping
            required_ticks = 3
            severity = "MEDIUM"
            
            if metric in config.ENGINE_A_METRICS:
                holt_state = state.holt_states.get(history_key)
                L_t = holt_state["level"] if holt_state else value
                if metric == "container.memory.percent":
                    limit = 100.0
                else:
                    limit = state.memory_limits.get(container, 8.0 * 1024 * 1024 * 1024)
                if L_t >= 0.90 * limit:
                    required_ticks = 1
                    severity = "HIGH"
                else:
                    required_ticks = 3
                    severity = "MEDIUM"
            elif metric == "container.cpu.utilization":
                is_extreme = z_score_val is not None and abs(z_score_val) > config.Z_SCORE_EXTREME_THRESHOLD
                if is_extreme:
                    state.extreme_ticks_counters[history_key] = state.extreme_ticks_counters.get(history_key, 0) + 1
                else:
                    state.extreme_ticks_counters[history_key] = 0
                has_sustained_extreme = state.extreme_ticks_counters.get(history_key, 0) >= 2
                if value >= 85.0:
                    required_ticks = 3
                    severity = "HIGH"
                elif has_sustained_extreme:
                    required_ticks = 3
                    severity = "MEDIUM"
                else:
                    required_ticks = 10
                    severity = "LOW"
            elif metric in ("container.network.io.usage.rx_bytes", "container.network.io.usage.tx_bytes"):
                rate = value
                network_capacity_limit = 100.0 * 1024.0 * 1024.0
                capacity_util = rate / network_capacity_limit
                if capacity_util >= 0.90:
                    required_ticks = 2
                    severity = "HIGH"
                else:
                    required_ticks = 3
                    severity = "MEDIUM"

            # Layer C: Trend Deceleration Override Gate (Step-Plateau Suppressor)
            # Layer D: State Promotion & Flicker Control
            previous_status = "HEALTHY"
            if container in state.metrics_cache and metric in state.metrics_cache[container]:
                previous_status = state.metrics_cache[container][metric].get("anomaly_status", "HEALTHY")

            status = "HEALTHY"
            if is_anomalous:
                if previous_status == "CRITICAL_ALERT":
                    status = "CRITICAL_ALERT"
                elif metric in config.ENGINE_A_METRICS:
                    holt_state = state.holt_states.get(history_key)
                    T_t = holt_state["trend"] if holt_state else 0.0
                    T_prev = holt_state["last_trend"] if holt_state else 0.0
                    
                    # Local Window Range Gate for Noise-Insulated Flatness Check
                    is_flat = False
                    if len(state.metrics_history[history_key]) >= 3:
                        window_vals = [state.metrics_history[history_key][i][1] for i in range(3)]
                        is_flat = (max(window_vals) - min(window_vals)) <= config.PLATEAU_NOISE_THRESHOLD_FRACTION * limit
                    
                    decay_count = state.pending_decay_counters.get(history_key, 0)
                    
                    # Step-Plateau Suppressor with 90% ceiling limit and timeout
                    if T_t < T_prev and is_flat and L_t < config.PLATEAU_SUPPRESSION_MAX_LEVEL * limit and decay_count < config.PENDING_DECAY_TIMEOUT_TICKS:
                        status = "PENDING_DECAY"
                        state.pending_decay_counters[history_key] = decay_count + 1
                    else:
                        state.pending_decay_counters[history_key] = 0
                        state.alert_counters[history_key] = state.alert_counters.get(history_key, 0) + 1
                        if state.alert_counters[history_key] >= required_ticks:
                            status = "CRITICAL_ALERT"
                        else:
                            status = "PENDING_ANOMALY"
                else:
                    state.alert_counters[history_key] = state.alert_counters.get(history_key, 0) + 1
                    if state.alert_counters[history_key] >= required_ticks:
                        status = "CRITICAL_ALERT"
                    else:
                        status = "PENDING_ANOMALY"
            else:
                state.alert_counters[history_key] = 0
                state.pending_decay_counters[history_key] = 0
                state.extreme_ticks_counters[history_key] = 0
                status = "HEALTHY"
                state.oom_predictions.pop(history_key, None)

            state.alert_states[history_key] = status
            evaluated_anomalies[history_key] = 1 if is_anomalous else 0
            
            # Save to Cache with metadata parameters (cleanly clamp time_to_failure and avoid Infinity in JSON)
            z_val = z_score_val if metric in config.ENGINE_B_METRICS else None
            ttf_val = None if (time_to_failure_val is None or time_to_failure_val == float('inf')) else time_to_failure_val
            raw_metric_name = raw_metric_names.get(history_key, metric)
            
            if container not in state.metrics_cache:
                state.metrics_cache[container] = {}
            state.metrics_cache[container][metric] = {
                "value": value,
                "raw_metric": raw_metric_name,
                "anomaly_status": status,
                "severity": severity,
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
                
                write_anomaly_alert(now_ts, container, metric, log_status, severity, z_val, ttf_val, slope_val, msg)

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
            await state.manager.broadcast({
                "container": container,
                "metric": metric,
                "raw_metric": raw_metric_name,
                "value": value,
                "anomaly_status": status,
                "severity": severity,
                "z_score": z_val,
                "time_to_failure": ttf_val,
                "slope": slope_val
            })
        except Exception as e:
            print(f"Error processing analytics for {container} - {metric}: {str(e)}", flush=True)
            continue

    # Bulk transaction write of raw telemetry to SQLite & run 2-day TTL pruning
    if processed_inputs:
        write_telemetry_metrics(now_ts, processed_inputs, evaluated_anomalies)
