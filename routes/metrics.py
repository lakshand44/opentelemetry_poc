import json
import gzip
from fastapi import APIRouter, Request

import config
from core import state

router = APIRouter()

@router.post("/v1/metrics")
@router.post("/v1/metrics/v1/metrics")
async def receive_metrics(request: Request, source: str = None):
    # Try header "x-source" if source query param not provided
    if not source:
        source = request.headers.get("x-source")
    
    try:
        body = await request.body()
        content_encoding = request.headers.get("content-encoding", "")
        if "gzip" in content_encoding or (len(body) > 2 and body[0] == 0x1f and body[1] == 0x8b):
            body = gzip.decompress(body)
        payload = json.loads(body.decode("utf-8"))
    except Exception as e:
        return {"status": "error", "message": f"Invalid body: {str(e)}"}

    if not source:
        # Auto-detect source based on payload properties
        if isinstance(payload, dict):
            if "resourceMetrics" in payload:
                source = "otel"
            elif "series" in payload:
                source = "datadog"
            elif "metrics" in payload:
                source = "newrelic"
            else:
                source = "otel"
        elif isinstance(payload, list):
            source = "newrelic"  # NR commonly sends lists of metric scopes
            for item in payload:
                if isinstance(item, dict):
                    if "series" in item:
                        source = "datadog"
                        break
                    elif "metrics" in item:
                        source = "newrelic"
                        break
        else:
            source = "otel"

    wrapped = {
        "source": source,
        "payload": payload
    }

    if state.fallback_queue is None:
        import asyncio
        state.fallback_queue = asyncio.Queue()

    if state.producer is None:
        # Fall back to in-memory queue when Kafka is not initialized yet
        await state.fallback_queue.put(wrapped)
        return {"status": "success"}

    try:
        import asyncio
        # Send with a short timeout of 0.5s to avoid blocking uvicorn on Kafka connection failure
        await asyncio.wait_for(
            state.producer.send_and_wait(config.KAFKA_TOPIC, json.dumps(wrapped).encode("utf-8")),
            timeout=0.5
        )
        return {"status": "success"}
    except Exception:
        # Fall back to in-memory queue on Kafka send failure or timeout
        await state.fallback_queue.put(wrapped)
        return {"status": "success"}
