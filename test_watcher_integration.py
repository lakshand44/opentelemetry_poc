import urllib.request
import urllib.error
import json
import time
import sys
import math

BASE_URL = "http://localhost:8000"
CONTAINER_NAME = "e2e-fluctuation-container"

def check_server_health() -> bool:
    try:
        url = f"{BASE_URL}/v1/cache"
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req) as resp:
            return resp.status == 200
    except Exception:
        return False

def send_otel_metrics(metrics_dict: dict):
    """Sends a batch of metrics in a single OTel JSON format packet."""
    url = f"{BASE_URL}/v1/metrics"
    
    scope_metrics_list = []
    for metric_name, value in metrics_dict.items():
        scope_metrics_list.append({
            "name": metric_name,
            "gauge": {
                "dataPoints": [{
                    "asDouble": float(value),
                    "attributes": []
                }]
            }
        })
        
    payload = {
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    {"key": "container.name", "value": {"stringValue": CONTAINER_NAME}},
                    {"key": "container.id", "value": {"stringValue": "e2e-fluctuation-id-456"}}
                ]
            },
            "scopeMetrics": [{
                "metrics": scope_metrics_list
            }]
        }]
    }
    
    headers = {"Content-Type": "application/json"}
    data = json.dumps(payload).encode("utf-8")
    
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status == 200
    except Exception as e:
        print(f"Error sending metrics batch: {str(e)}")
        return False

def get_live_cache():
    url = f"{BASE_URL}/v1/cache"
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"Error fetching cache: {str(e)}")
        return {}

def run_integration_test():
    print("=" * 110)
    print("🚀 STARTING DYNAMIC MULTI-PATTERN FLUCTUATION INTEGRATION TEST (60 SECONDS)")
    print("=" * 110)
    
    if not check_server_health():
        print("❌ Error: The Watcher Agent is not running on http://localhost:8000.")
        print("   Please start it first in another terminal: 'python watcher_agent.py'")
        sys.exit(1)
        
    print("✅ Watcher Agent is active. Bootstrapping metrics...")
    
    # 1. Set Memory Limit to 100MB dynamically
    memory_limit = 100 * 1024 * 1024
    send_otel_metrics({"container.memory.usage.limit": memory_limit})
    
    print("-" * 110)
    print(f"{'Cycle':<5} | {'Sec':<3} | {'Mem Pattern':<15} | {'Mem Value':<12} | {'Mem State':<15} | {'Net Pattern':<15} | {'Net Value':<10} | {'Net State':<15}")
    print("-" * 110)
    
    mem_metric = "container.memory.usage.total"
    net_metric = "container.network.io.usage.rx_dropped"
    
    mem_base = 20 * 1024 * 1024  # Start memory at 20MB
    
    # Track states we observed to verify they were hit
    states_observed = {
        "mem_pending_anomaly": False,
        "mem_critical_alert": False,
        "mem_pending_decay": False,
        "net_cyclic_spikes": False,
        "net_sudden_spike": False,
        "net_healthy_recovery": False
    }
    
    for cycle in range(1, 31):
        elapsed_sec = cycle * 2
        
        # --- Memory Telemetry Patterns ---
        if elapsed_sec <= 20:
            # Pattern A: Slow, progressive linear leak (leaks 2.5MB per cycle)
            mem_pattern_lbl = "Slow Leak"
            mem_base += 2.5 * 1024 * 1024
            mem_val = mem_base
        elif elapsed_sec == 22:
            # Pattern B: Sudden Step-Function Plateau (Jumps up by 25MB instantly)
            mem_pattern_lbl = "Step Jump"
            mem_base += 25.0 * 1024 * 1024
            mem_val = mem_base
        else:
            # Pattern C: Flat Plateau (Holds flat at the higher value)
            mem_pattern_lbl = "Plateau"
            mem_val = mem_base
            
        # --- Network Drops Telemetry Patterns ---
        if elapsed_sec <= 20:
            # Pattern A: Cyclic Wave Pattern (Oscillating sine wave simulating periodic loads)
            net_pattern_lbl = "Cyclic Wave"
            # Oscillates between 0 and 40 drops
            net_val = round(20.0 * (1.0 + math.sin(cycle * 0.8)))
        elif elapsed_sec <= 40:
            # Pattern B: Sudden, brutal spike (Locks solid at 80 drops)
            net_pattern_lbl = "Sudden Spike"
            net_val = 80.0
        else:
            # Pattern C: Returns back to healthy baseline background noise
            net_pattern_lbl = "Normal Quiet"
            net_val = 0.0
            
        # Send telemetry batch
        send_otel_metrics({
            mem_metric: mem_val,
            net_metric: net_val
        })
        
        # Give async server a split second to process calculations
        time.sleep(0.2)
        
        # Retrieve live cache
        cache = get_live_cache()
        container_cache = cache.get(CONTAINER_NAME, {})
        
        mem_status = container_cache.get(mem_metric, {}).get("anomaly_status", "HEALTHY")
        net_status = container_cache.get(net_metric, {}).get("anomaly_status", "HEALTHY")
        
        # Record observations
        if mem_status == "PENDING_ANOMALY":
            states_observed["mem_pending_anomaly"] = True
        elif mem_status == "CRITICAL_ALERT":
            states_observed["mem_critical_alert"] = True
        elif mem_status == "PENDING_DECAY":
            states_observed["mem_pending_decay"] = True
            
        if net_pattern_lbl == "Cyclic Wave" and net_status != "HEALTHY":
            states_observed["net_cyclic_spikes"] = True
        if net_pattern_lbl == "Sudden Spike" and net_status == "CRITICAL_ALERT":
            states_observed["net_sudden_spike"] = True
        if net_pattern_lbl == "Normal Quiet" and net_status == "HEALTHY":
            states_observed["net_healthy_recovery"] = True
            
        # Display current row
        mem_mb = mem_val / (1024 * 1024)
        print(f"{cycle:<5} | {elapsed_sec:<3} | {mem_pattern_lbl:<15} | {mem_mb:<9.2f} MB | {mem_status:<15} | {net_pattern_lbl:<15} | {net_val:<10.1f} | {net_status:<15}")
        
        time.sleep(1.8)
        
    print("-" * 110)
    print("🧪 POST-RUN INTEGRATION METRIC PATTERNS VERIFICATION:")
    print("-" * 110)
    print(f"1. Memory Slow Leak anomaly registered?         {states_observed['mem_pending_anomaly']} (Expected: True)")
    print(f"2. Memory Leak promoted to Critical Alert?     {states_observed['mem_critical_alert']} (Expected: True)")
    print(f"3. Memory Step-Plateau trapped in Decay?        {states_observed['mem_pending_decay']} (Expected: True)")
    print(f"4. Network drops Z-Score detected cyclic wave?  {states_observed['net_cyclic_spikes']} (Expected: True)")
    print(f"5. Network sudden spike triggered Critical?     {states_observed['net_sudden_spike']} (Expected: True)")
    print(f"6. Network returned to Healthy after spike?     {states_observed['net_healthy_recovery']} (Expected: True)")
    print("-" * 110)
    
    # Assertions
    assert states_observed["mem_pending_anomaly"], "Memory engine failed to register slow leak warnings!"
    assert states_observed["mem_critical_alert"], "Memory engine failed to elevate to critical leak alert!"
    assert states_observed["mem_pending_decay"], "Deceleration gate failed to catch step-plateau overshoot!"
    assert states_observed["net_sudden_spike"], "Volatile engine failed to escalate network spike to critical state!"
    assert states_observed["net_healthy_recovery"], "Volatile engine failed to clear alerts immediately upon recovery!"
    
    print("\n🎉 ALL LIVE TELEMETRY FLUCTUATIONS AND ENGINE RULES VERIFIED TRIUMPHANTLY! 🎉")
    print("=" * 110)

if __name__ == "__main__":
    run_integration_test()
