"""Every model the ops copilot returns, in one place."""

from pydantic import BaseModel, Field


class Evidence(BaseModel):
    source: str = Field(description="metrics or logs")
    detail: str
    query: str | None = Field(default=None, description="The PromQL or LogQL behind it, to rerun")


class Cause(BaseModel):
    title: str
    confidence: str = Field(description="high, medium or low")
    score: float
    evidence: list[Evidence]


class Spike(BaseModel):
    service: str
    start: str | None = Field(description="Local time the errors rose above baseline")
    end: str | None = Field(description="Local time they fell back, or null if still elevated")
    peak_at: str | None
    peak_errors_per_min: float
    baseline_errors_per_min: float
    total_errors: int
    by_route_status: dict[str, int] = Field(description="'<service> <route> <status>' -> count in the spike")


class LogGroup(BaseModel):
    service: str
    level: str
    message: str
    count: int
    example: dict


class IncidentReport(BaseModel):
    question: str
    timezone: str
    window: str
    summary: str = Field(description="Plain-language answer")
    spike: Spike
    causes: list[Cause] = Field(description="Most likely first")
    top_log_messages: list[LogGroup]
    sample_correlation_ids: list[str] = Field(description="Feed one to trace_request to follow a failing request")
    next_steps: list[str]


class ServiceHealth(BaseModel):
    service: str
    up: bool
    requests_per_s: float
    error_ratio: float
    p95_ms: float | None


class HealthReport(BaseModel):
    at: str
    services: list[ServiceHealth]
    shed_per_s: float
    failing_calls: dict[str, float] = Field(description="'caller -> target: outcome' -> calls/s")


class LogLine(BaseModel):
    time: str
    service: str
    level: str
    line: dict | str


class LogSearchResult(BaseModel):
    query: str
    count: int
    lines: list[LogLine]


class OrderTimeline(BaseModel):
    order_id: str
    order: dict | None
    logs: list[LogLine]
