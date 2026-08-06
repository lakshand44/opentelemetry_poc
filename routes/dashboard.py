from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

import config
from core import state

router = APIRouter()

@router.get("/", response_class=HTMLResponse)
async def get_dashboard():
    try:
        with open("watcher_agent_wireframe.html", "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read(), status_code=200)
    except Exception:
        return HTMLResponse(content=config.HTML_CONTENT, status_code=200)

@router.get("/v1/cache")
async def get_cache():
    return state.metrics_cache

@router.delete("/v1/cache")
@router.post("/v1/clear")
async def clear_cache():
    try:
        state.metrics_cache.clear()
        state.container_history.clear()
        state.container_names.clear()
        state.metrics_history.clear()
        state.memory_limits.clear()
        state.alert_counters.clear()
        state.pending_decay_counters.clear()
        state.extreme_ticks_counters.clear()
        state.alert_states.clear()
        state.oom_predictions.clear()
        state.z_scores_tracker.clear()
        state.memory_slopes_tracker.clear()
        state.holt_states.clear()
        return {"status": "success", "message": "All caches cleared successfully"}
    except Exception as e:
        return {"status": "error", "message": str(e)}

@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await state.manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        state.manager.disconnect(websocket)

from pydantic import BaseModel

class TogglePayload(BaseModel):
    active: bool

@router.get("/v1/assets")
async def get_assets():
    assets_list = []
    for name, info in state.discovered_assets.items():
        assets_list.append({
            "name": name,
            "active": info["active"],
            "type": info["type"],
            "metrics": list(info["metrics"])
        })
    return assets_list

@router.post("/v1/assets/{asset_id}/toggle")
async def toggle_asset(asset_id: str, payload: TogglePayload):
    from services.db_service import update_asset_active_status, write_audit_log
    if asset_id in state.discovered_assets:
        state.discovered_assets[asset_id]["active"] = payload.active
        update_asset_active_status(asset_id, 1 if payload.active else 0)
        status_text = "Enabled" if payload.active else "Disabled"
        write_audit_log("WATCH_TOGGLE", f"{status_text} monitoring for asset: {asset_id}")
        return {"status": "success", "message": f"Asset {asset_id} toggle set to {payload.active}"}
    return {"status": "error", "message": f"Asset {asset_id} not found"}

class ResolveAlertPayload(BaseModel):
    container: str
    metric: str

class ThresholdsPayload(BaseModel):
    p2: float
    p3: float

@router.post("/v1/assets/{asset_id}/thresholds")
async def update_asset_thresholds(asset_id: str, payload: ThresholdsPayload):
    from services.db_service import write_audit_log
    write_audit_log("LIMIT_CHANGE", f"Updated thresholds for {asset_id}: P2={payload.p2}%, P3={payload.p3}%")
    return {"status": "success"}

@router.get("/v1/audit")
async def get_audit():
    from services.db_service import get_audit_logs
    return get_audit_logs()

@router.post("/v1/alerts/resolve")
async def resolve_alert(payload: ResolveAlertPayload):
    from services.db_service import resolve_anomaly_alert, write_audit_log
    resolve_anomaly_alert(payload.container, payload.metric)
    write_audit_log("ALERT_RESOLVE", f"Manually resolved alert on {payload.container} for metric {payload.metric}")
    return {"status": "success"}

@router.get("/v1/alerts/history")
async def get_history(container: str, metric: str):
    from services.db_service import get_alert_history
    return get_alert_history(container, metric)

@router.get("/v1/alerts/unresolved")
async def get_unresolved_alerts():
    import sqlite3
    conn = sqlite3.connect(config.DB_FILE)
    cursor = conn.cursor()
    try:
        cursor.execute("""
            SELECT id, timestamp, container, metric, status, severity, message 
            FROM anomaly_alerts 
            WHERE (resolved = 0 OR resolved IS NULL)
            GROUP BY container, metric
            ORDER BY timestamp DESC;
        """)
        rows = cursor.fetchall()
        return [{
            "id": r[0],
            "timestamp": r[1],
            "container": r[2],
            "metric": r[3],
            "status": r[4],
            "severity": r[5],
            "message": r[6]
        } for r in rows]
    except Exception as e:
        print(f"Database error fetching unresolved alerts: {str(e)}", flush=True)
        return []
    finally:
        conn.close()

@router.get("/v1/alerts/resolved")
async def get_resolved_alerts():
    import sqlite3
    conn = sqlite3.connect(config.DB_FILE)
    cursor = conn.cursor()
    try:
        cursor.execute("""
            SELECT id, timestamp, container, metric, status, severity, message 
            FROM anomaly_alerts 
            WHERE resolved = 1
            GROUP BY container, metric
            ORDER BY timestamp DESC;
        """)
        rows = cursor.fetchall()
        return [{
            "id": r[0],
            "timestamp": r[1],
            "container": r[2],
            "metric": r[3],
            "status": r[4],
            "severity": r[5],
            "message": r[6]
        } for r in rows]
    except Exception as e:
        print(f"Database error fetching resolved alerts: {str(e)}", flush=True)
        return []
    finally:
        conn.close()
