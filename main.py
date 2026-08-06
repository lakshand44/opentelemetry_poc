import asyncio
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from routes.metrics import router as metrics_router
from routes.dashboard import router as dashboard_router
from services.db_service import restore_telemetry_cache
from core.kafka_worker import init_kafka_producer, kafka_consumer_worker, fallback_consumer_worker

app = FastAPI(title="Watcher Realtime AIOps Dashboard")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register APIRouters
app.include_router(metrics_router)
app.include_router(dashboard_router)

@app.on_event("startup")
async def startup_event():
    # Warm up caches first
    restore_telemetry_cache()
    # Initialize Kafka producer in background
    asyncio.create_task(init_kafka_producer())
    # Start background Kafka consumer
    asyncio.create_task(kafka_consumer_worker())
    # Start fallback in-memory consumer
    asyncio.create_task(fallback_consumer_worker())

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
