import uvicorn
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import gzip
import json
from typing import List, Dict, Tuple

app = FastAPI(title="Watcher Realtime Dashboard")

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

# Global container history mapping.
# Layout: { container_id: (previous_cpu_total, previous_system_total) }
# We use the OTLP payload timeUnixNano (in nanoseconds) as the system total baseline.
container_history: Dict[str, Tuple[float, float]] = {}

# Map container_id to human-readable service/container name
container_names: Dict[str, str] = {}

HTML_CONTENT = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Watcher Realtime Dashboard</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap" rel="stylesheet">
    <style>
        * {
            box-sizing: border-box;
            margin: 0;
            padding: 0;
        }
        body {
            font-family: 'Inter', sans-serif;
            background-color: #0b0f19;
            color: #f1f5f9;
            padding: 2rem;
            min-height: 100vh;
        }
        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 2rem;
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
        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(340px, 1fr));
            gap: 1.5rem;
        }
        .card {
            background: rgba(30, 41, 59, 0.4);
            backdrop-filter: blur(12px);
            -webkit-backdrop-filter: blur(12px);
            border: 1px solid rgba(255, 255, 255, 0.05);
            border-radius: 12px;
            padding: 1.5rem;
            transition: all 0.3s ease;
            box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1), 0 2px 4px -2px rgba(0, 0, 0, 0.1);
        }
        .card:hover {
            transform: translateY(-2px);
            border-color: rgba(56, 189, 248, 0.2);
            box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.3), 0 4px 6px -4px rgba(0, 0, 0, 0.3);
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
        <h1>📈 Watcher Realtime Dashboard</h1>
        <div class="status">
            <div id="status-dot" class="status-dot"></div>
            <span id="status-text">Disconnected</span>
        </div>
    </header>
    <div id="grid" class="grid">
        <!-- Container Cards dynamically populated -->
    </div>

    <script>
        const wsProtocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${wsProtocol}//${window.location.host}/ws`;
        let ws;
        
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
                                updateMetric(container, metric, data[container][metric], false);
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
                updateMetric(data.container, data.metric, data.value, true);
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
        
        function updateMetric(container, metric, value, triggerFlash = true) {
            const grid = document.getElementById('grid');
            let cardId = `card-${container}`;
            let card = document.getElementById(cardId);
            
            if (!card) {
                card = document.createElement('div');
                card.id = cardId;
                card.className = 'card';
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
            
            if (!metricRow) {
                metricRow = document.createElement('div');
                metricRow.id = metricId;
                metricRow.innerHTML = `
                    <div class="metric-row">
                        <span class="metric-name">${getCleanMetricName(metric)}</span>
                        <span id="val-${metricId}" class="metric-value">${formattedVal}</span>
                    </div>
                    ${isPercent ? `<div class="metric-bar-container"><div id="bar-${metricId}" class="metric-bar" style="width: ${percentValue}%"></div></div>` : ''}
                `;
                metricsContainer.appendChild(metricRow);
            } else {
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
    return HTML_CONTENT

@app.get("/v1/cache")
async def get_cache():
    return metrics_cache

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
    current_cpu_totals = {}
    current_system_totals = {}

    resource_metrics = payload.get("resourceMetrics", [])
    for rm in resource_metrics:
        resource = rm.get("resource", {})
        res_attrs = get_attributes(resource)
        
        container_id = res_attrs.get("container.id")
        container_name = res_attrs.get("container.name") or res_attrs.get("service.name") or "unknown"
        
        if container_id and container_name != "unknown":
            container_names[container_id] = container_name
            
        scope_metrics = rm.get("scopeMetrics", [])
        for sm in scope_metrics:
            metrics = sm.get("metrics", [])
            for metric in metrics:
                metric_name = metric.get("name", "unknown")
                
                # IGNORE pre-calculated container.cpu.utilization from the OTel collector.
                # This ensures the OTel average-calculated values do not override our precise manual delta rate calculations.
                if metric_name == "container.cpu.utilization":
                    continue
                
                data_points = []
                if "gauge" in metric:
                    data_points = metric["gauge"].get("dataPoints", [])
                elif "sum" in metric:
                    data_points = metric["sum"].get("dataPoints", [])
                
                for dp in data_points:
                    dp_attrs = get_attributes(dp)
                    
                    cid = dp_attrs.get("container.id") or container_id
                    sys_attr_val = dp_attrs.get("system.cpu.usage") or res_attrs.get("system.cpu.usage")
                    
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
                        # Extract the exact cgroup metrics
                        if metric_name == "container.cpu.usage.total":
                            current_cpu_totals[cid] = val
                            # Map system total time baseline using timeUnixNano from OTLP payload
                            time_nano_str = dp.get("timeUnixNano")
                            if time_nano_str:
                                current_system_totals[cid] = float(time_nano_str)
                        
                        # Process and map other metrics (e.g. memory, network, etc.)
                        if metric_name not in ("container.cpu.usage.total", "container.cpu.usage.system", "system.cpu.usage"):
                            name_to_use = container_names.get(cid, cid)
                            if name_to_use not in metrics_cache:
                                metrics_cache[name_to_use] = {}
                            metrics_cache[name_to_use][metric_name] = val
                            
                            await manager.broadcast({
                                "container": name_to_use,
                                "metric": metric_name,
                                "value": val
                            })

    # Exact Mathematical Delta Execution Layer
    for cid in current_cpu_totals:
        if cid in current_system_totals:
            curr_cpu = current_cpu_totals[cid]
            curr_sys = current_system_totals[cid]
            
            if cid in container_history:
                prev_cpu, prev_sys = container_history[cid]
                
                delta_cpu = curr_cpu - prev_cpu
                delta_system = curr_sys - prev_sys
                
                # Rule: if delta_cpu is 0 or extremely close to 0 (background noise threshold), force 0.0% immediately.
                # Threshold set to 1,000,000 ns (1ms of CPU usage over 2s is negligible background noise).
                if delta_cpu <= 1000000:
                    realtime_cpu_percentage = 0.0
                else:
                    if delta_system > 0:
                        realtime_cpu_percentage = (delta_cpu / delta_system) * 100.0
                    else:
                        realtime_cpu_percentage = 0.0
                        
                # Ensure rate calculations are scaled properly and bounded
                realtime_cpu_percentage = max(0.0, min(100.0, realtime_cpu_percentage))
                
                name_to_use = container_names.get(cid, cid)
                
                # Print live outcome straight to the terminal
                print(f"📈 [WATCHER REALTIME DETECTED] Service: {name_to_use} | Metric: CPU Utilization | Value: {realtime_cpu_percentage:.2f}%", flush=True)
                
                # Cache and broadcast CPU utilization values (capping at 0.0 to 1.0 for progress bar scale)
                if name_to_use not in metrics_cache:
                    metrics_cache[name_to_use] = {}
                metrics_cache[name_to_use]["container.cpu.utilization"] = realtime_cpu_percentage / 100.0
                
                await manager.broadcast({
                    "container": name_to_use,
                    "metric": "container.cpu.utilization",
                    "value": realtime_cpu_percentage / 100.0
                })
            
            # Cache Management: Save baseline values for the next scrape loop
            container_history[cid] = (curr_cpu, curr_sys)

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
