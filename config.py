import os

DB_FILE = "watcher_observability.db"

# Kafka settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = "watcher_metrics_topic"

# Engine A configuration tunables
HOLT_ALPHA = 0.5
HOLT_BETA = 0.5
MONOTONICITY_WINDOW_SIZE = 3      # N samples for rolling average
MONOTONICITY_LOOKBACK_OFFSET = 4  # Lookback offset (seconds/samples)
MONOTONICITY_CLAMP_FRACTION = 1e-6
SHARP_DROP_THRESHOLD_FRACTION = 0.05

# Engine C Tunable Plateau Suppressor Constants
PLATEAU_NOISE_THRESHOLD_FRACTION = 0.001  # Max allowed range for flatness as fraction of Limit
PENDING_DECAY_TIMEOUT_TICKS = 15          # Max consecutive ticks allowed in PENDING_DECAY
PLATEAU_SUPPRESSION_MAX_LEVEL = 0.90      # Max Level fraction above which suppression is disabled

# Engine B Tunable Context Matrix Constants
MIN_TOD_SAMPLES = 100                 # Min historical samples required for baseline
Z_SCORE_EXTREME_THRESHOLD = 5.0       # Z-score limit above which CPU debouncing scales to 3 ticks

# Metric translation mapping
METRIC_TRANSLATION_MAP = {
    # Memory metrics
    "system.mem.pct": "container.memory.percent",
    "memory.usage": "container.memory.usage.total",
    
    # Restart counts
    "k8s.pod.restart_count": "container.restarts",
    
    # Storage/Disk
    "disk.percent": "system.disk.utilization",
    
    # CPU
    "system.cpu.utilization": "container.cpu.utilization",
    "cpu.percent": "container.cpu.utilization",
    
    # Response times
    "apm.transaction.duration": "http.response_time",
    "latency": "http.response_time",
    
    # Error rates
    "apm.error.percent": "http.error_rate",
    
    # Network
    "network.io.rx_bytes": "container.network.io.usage.rx_bytes",
    "network.io.tx_bytes": "container.network.io.usage.tx_bytes",

    # Added New Relic & CloudWatch mappings
    "aws.sqs.ApproximateNumberOfMessagesVisible": "aws.sqs.queue_depth",
    "newrelic.goldenmetrics.infra.host.networkTrafficRx": "container.network.io.usage.rx_bytes",
    "aws.ec2.EBSWriteOps": "container.blockio.io_write_ops",
    "apm.mobile.transaction.duration": "http.response_time",
    "apm.service.transaction.apdex": "apm.apdex_score",
    "aws.dynamodb.AccountProvisionedWriteCapacityUtilization": "db.capacity_utilization",
    "aws.lambda.Duration.byFunctionAlias": "aws.lambda.duration",
    "aws.lambda.Errors.byFunction": "aws.lambda.errors",
    "aws.ec2.CPUUtilization": "container.cpu.utilization",
}

# Target metric categories
ENGINE_A_METRICS = {
    "container.memory.usage.total",
    "container.memory.percent",
    "container.memory.file",
    "container.restarts",
    "system.disk.utilization",
    "aws.sqs.queue_depth",
    "container.blockio.io_write_ops"
}

ENGINE_B_METRICS = {
    "container.cpu.utilization",
    "http.response_time",
    "http.error_rate",
    "container.network.io.usage.rx_bytes",
    "container.network.io.usage.tx_bytes",
    "container.network.io.usage.rx_dropped",
    "container.network.io.usage.tx_dropped",
    "container.blockio.io_service_bytes_recursive",
    "db.connections.active",
    "db.slow_queries.count",
    "db.deadlocks.count",
    "k8s.pod.count",
    "k8s.node.count",
    "aws.lambda.invocations",
    "db.capacity_utilization",
    "apm.apdex_score",
    "aws.lambda.duration",
    "aws.lambda.errors"
}

# Maximum capacity limits for converting raw metrics to percentages
# Used in the Real-Time Threshold Breach Evaluator to normalize all values to 0-100%
METRIC_CAPACITY_LIMITS = {
    # Memory (bytes) - assume 8GB capacity per container
    "container.memory.usage.total": 8 * 1024 * 1024 * 1024,   # 8 GB
    "container.memory.file": 4 * 1024 * 1024 * 1024,           # 4 GB

    # Storage / Block IO
    "container.blockio.io_write_ops": 10000,                    # 10k IOPS max
    "container.blockio.io_service_bytes_recursive": 500 * 1024 * 1024,  # 500 MB/s

    # Network (bytes)
    "container.network.io.usage.rx_bytes": 125 * 1024 * 1024,  # 1 Gbps = 125 MB/s
    "container.network.io.usage.tx_bytes": 125 * 1024 * 1024,
    "container.network.io.usage.rx_dropped": 1000,
    "container.network.io.usage.tx_dropped": 1000,

    # Queue depth
    "aws.sqs.queue_depth": 1000,                                # 1000 messages max

    # Database
    "db.connections.active": 500,                               # 500 connections max
    "db.slow_queries.count": 100,
    "db.deadlocks.count": 50,
    "db.capacity_utilization": 100,                             # Already 0-100

    # Kubernetes
    "k8s.pod.count": 200,
    "k8s.node.count": 50,
    "container.restarts": 100,

    # Serverless
    "aws.lambda.invocations": 10000,
    "aws.lambda.duration": 30,                                  # 30 seconds max
    "aws.lambda.errors": 500,

    # APM
    "http.response_time": 10,                                   # 10 seconds max
    "http.error_rate": 100,                                     # Already 0-100%
    "apm.apdex_score": 1.0,                                    # Apdex is 0-1
    "system.disk.utilization": 100,                             # Already 0-100%
}

# Source-specific mappings
SOURCE_MAPPINGS = {
    "otel": {
        "system.cpu.utilization": "container.cpu.utilization",
        "system.memory.usage": "container.memory.percent",
        "k8s.pod.restart_count": "container.restarts",
    },
    "newrelic": {
        "newrelic.goldenmetrics.infra.host.networkTrafficRx": "container.network.io.usage.rx_bytes",
        "aws.sqs.ApproximateNumberOfMessagesVisible": "aws.sqs.queue_depth",
        "apm.service.transaction.apdex": "apm.apdex_score",
        "aws.ec2.CPUUtilization": "container.cpu.utilization",
    },
    "datadog": {
        "system.cpu.user": "container.cpu.utilization",
        "system.mem.pct": "container.memory.percent",
        "kubernetes.containers.restarts": "container.restarts",
    }
}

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
