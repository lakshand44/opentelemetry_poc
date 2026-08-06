from pydantic import BaseModel
from typing import Optional

class MetricUpdate(BaseModel):
    container: str
    metric: str
    value: float
    anomaly_status: str
    severity: Optional[str] = None
    z_score: Optional[float] = None
    time_to_failure: Optional[float] = None
    slope: Optional[float] = None
