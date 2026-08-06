import time
import random
import requests

ENDPOINT = "http://localhost:8000/v1/metrics?source=newrelic"

def main():
    print("🚀 Starting Mock Telemetry Generator...")
    print(f"📡 Ingestion Endpoint: {ENDPOINT}\n")
    
    # State tracking
    sqs_queue_depth = 50.0
    tick = 0
    
    while True:
        try:
            # 1. Update states
            sqs_queue_depth += 1.2
            
            # Memory lifecycle simulation for web-server-01 (Engine A)
            # Ticks 0 to 25: Memory increases from 20% to 82.5% (2.5% / sec)
            # Ticks 26 to 45: Flatlines at 85% with tiny noise to test the Step-Plateau Suppressor (triggers PENDING_DECAY)
            # Tick 46: Server restart! Drops immediately to 20% to test Holt's trend reset
            # Ticks 47+: Repeat cycle.
            cycle_tick = tick % 47
            if cycle_tick <= 25:
                memory_percent = 20.0 + cycle_tick * 2.5
            elif cycle_tick <= 45:
                memory_percent = 85.0 + random.uniform(-0.02, 0.02)
            else:
                memory_percent = 20.0
                print("🔄 [Generator Server Restart] Dropping memory percent back to 20% for web-server-01")
            
            # CPU spike state machine
            # Baseline = 30%. Inject a 3-second spike of 94% CPU every 45 seconds to test debouncing.
            cpu_cycle_tick = tick % 45
            if cpu_cycle_tick in (42, 43, 44):
                cpu_usage_ws01 = 94.0 + random.uniform(-1.0, 1.0)
                cpu_usage_ws02 = 94.0 + random.uniform(-1.0, 1.0)
            else:
                cpu_usage_ws01 = 30.0 + random.uniform(-5.0, 5.0)
                cpu_usage_ws02 = 30.0 + random.uniform(-5.0, 5.0)
                
            # DynamoDB Consumed capacity units: volatile around baseline 40
            dynamodb_units = 40.0 + random.uniform(-8.0, 8.0)
            
            # EBS Write Ops: simulated as monotonically growing write ops counter
            ebs_write_ops_ws01 = 1000.0 + tick * 15.0
            ebs_write_ops_ws02 = 800.0 + tick * 12.0
            
            # 2. Build the New Relic JSON payload list
            current_time_ms = int(time.time() * 1000)
            
            metrics = [
                # web-server-01 CPU (Engine B)
                {
                    "name": "aws.ec2.CPUUtilization",
                    "value": cpu_usage_ws01,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "web-server-01",
                        "container.name": "web-server-01"
                    }
                },
                # web-server-02 CPU (Engine B)
                {
                    "name": "aws.ec2.CPUUtilization",
                    "value": cpu_usage_ws02,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "web-server-02",
                        "container.name": "web-server-02"
                    }
                },
                # web-server-01 EBS write ops (Engine A)
                {
                    "name": "aws.ec2.EBSWriteOps",
                    "value": ebs_write_ops_ws01,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "web-server-01",
                        "container.name": "web-server-01"
                    }
                },
                # web-server-02 EBS write ops (Engine A)
                {
                    "name": "aws.ec2.EBSWriteOps",
                    "value": ebs_write_ops_ws02,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "web-server-02",
                        "container.name": "web-server-02"
                    }
                },
                # orders-dead-letter-queue SQS depth (Engine A)
                {
                    "name": "aws.sqs.ApproximateNumberOfMessagesVisible",
                    "value": sqs_queue_depth,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "orders-dead-letter-queue",
                        "container.name": "orders-dead-letter-queue"
                    }
                },
                # users-db-primary DynamoDB Consumed units (Engine B)
                {
                    "name": "aws.dynamodb.ConsumedWriteCapacityUnits",
                    "value": dynamodb_units,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "users-db-primary",
                        "container.name": "users-db-primary"
                    }
                },
                # web-server-01 memory (Engine A)
                {
                    "name": "system.mem.pct",
                    "value": memory_percent,
                    "timestamp": current_time_ms,
                    "attributes": {
                        "service.name": "web-server-01",
                        "container.name": "web-server-01"
                    }
                }
            ]
            
            payload = [{"metrics": metrics}]
            
            # Send HTTP POST request
            resp = requests.post(ENDPOINT, json=payload, timeout=2.0)
            if resp.status_code == 200:
                print(f"[Tick {tick}] Sent SQS Queue Depth = {sqs_queue_depth:.1f} | "
                      f"Host CPU = {cpu_usage_ws01:.1f}% | "
                      f"Memory = {memory_percent:.1f}% | "
                      f"DynamoDB = {dynamodb_units:.1f} units | "
                      f"EBS Write Ops = {ebs_write_ops_ws01:.0f}", flush=True)
            else:
                print(f"⚠️ [Tick {tick}] Ingestion endpoint returned HTTP {resp.status_code}: {resp.text}", flush=True)
                
        except Exception as e:
            print(f"❌ [Tick {tick}] Ingestion request error: {str(e)}", flush=True)
            
        tick += 1
        time.sleep(1.0)

if __name__ == "__main__":
    main()
