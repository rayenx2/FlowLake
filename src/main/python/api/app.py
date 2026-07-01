"""
FlowLake API.

FastAPI service that orchestrates and monitors the distributed data
processing pipeline (extract -> transform -> data quality validation -> load).
Provides health checks, pipeline triggers, run history, data quality reports,
and aggregate metrics for dashboards.

Page routes (/, /analytics, /runs, /customers) serve the dashboard's HTML.
All data endpoints live under /api/* to keep that separation unambiguous.

Author: Rayen Lassoued
GitHub: github.com/Hamilas
"""

import logging
import os
import sys
import time
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# Allow running both as a package and as a script
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pipeline_runner  # noqa: E402

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("dataflow_distributed")

APP_NAME = "FlowLake"
APP_VERSION = "1.0.0"

app = FastAPI(
    title=APP_NAME,
    description="Distributed data processing pipeline API — Spark/Delta-style ETL, "
                 "data quality monitoring, and pipeline orchestration.",
    version=APP_VERSION,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=os.environ.get("CORS_ORIGINS", "*").split(","),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def log_requests(request: Request, call_next):
    """Log every incoming request with method, path, status and latency."""
    start = time.perf_counter()
    response = await call_next(request)
    duration_ms = (time.perf_counter() - start) * 1000
    logger.info(
        "%s %s -> %s (%.2fms)",
        request.method,
        request.url.path,
        response.status_code,
        duration_ms,
    )
    return response


class PipelineRunRequest(BaseModel):
    """Request body for triggering a pipeline run."""

    n_records: int = Field(
        default=5000,
        ge=1,
        le=1_000_000,
        description="Number of synthetic transaction records to process if no input data exists.",
    )


FRONTEND_DIR = Path(__file__).resolve().parents[4] / "frontend"
if FRONTEND_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(FRONTEND_DIR)), name="static")


def _serve_page(filename: str):
    page_file = FRONTEND_DIR / filename
    if page_file.exists():
        return FileResponse(str(page_file))
    return {"service": APP_NAME, "version": APP_VERSION, "docs": "/docs"}


@app.get("/")
def page_overview():
    """Serve the dashboard overview page (KPIs, trigger run, architecture)."""
    return _serve_page("index.html")


@app.get("/analytics")
def page_analytics():
    """Serve the revenue analytics page."""
    return _serve_page("analytics.html")


@app.get("/runs")
def page_runs():
    """Serve the run history / data quality page."""
    return _serve_page("runs.html")


@app.get("/customers")
def page_customers():
    """Serve the customer lookup page."""
    return _serve_page("customers.html")


@app.get("/api/health")
def health():
    """Service health check."""
    return {"status": "ok", "service": APP_NAME, "version": APP_VERSION}


@app.post("/api/pipeline/run")
def trigger_pipeline_run(payload: PipelineRunRequest = PipelineRunRequest()):
    """Run the ETL pipeline (extract -> transform -> validate -> load)."""
    try:
        result = pipeline_runner.run_pipeline(n_records=payload.n_records)
    except Exception as exc:  # noqa: BLE001
        logger.exception("Pipeline run failed")
        raise HTTPException(status_code=500, detail=f"Pipeline run failed: {exc}") from exc

    return {"status": "completed", "run": result.__dict__}


@app.get("/api/pipeline/status")
def pipeline_status():
    """Return current pipeline status and last run summary."""
    return pipeline_runner.get_status()


@app.get("/api/quality/report")
def quality_report():
    """Return the latest data quality check summary."""
    return pipeline_runner.get_latest_quality_report()


@app.get("/api/metrics")
def metrics():
    """Return aggregate pipeline metrics for dashboards."""
    return pipeline_runner.get_metrics()


@app.get("/api/pipeline/history")
def pipeline_history(limit: int = Query(default=10, ge=1, le=20)):
    """Return recent pipeline run history."""
    history = pipeline_runner.STATE.run_history[-limit:]
    return {"count": len(history), "runs": [r.__dict__ for r in reversed(history)]}


@app.get("/api/pipeline/run/{run_id}")
def pipeline_run_detail(run_id: str):
    """Return details for a specific pipeline run by ID."""
    for run in pipeline_runner.STATE.run_history:
        if run.run_id == run_id:
            return run.__dict__
    raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")


@app.get("/api/datasets")
def datasets():
    """Return tracked dataset locations and their current state on disk."""
    return pipeline_runner.get_dataset_overview()


@app.get("/api/customers")
def customers(
    limit: int = Query(default=20, ge=1, le=200),
    search: str | None = Query(default=None, description="Filter customer IDs by substring (case-insensitive)"),
):
    """List real customer IDs from the last processed run, ranked by lifetime value."""
    return pipeline_runner.list_customers(limit=limit, search=search)


@app.get("/api/analytics")
def analytics():
    """Return real revenue/volume breakdowns by country and category."""
    return pipeline_runner.get_analytics()


@app.get("/api/customers/{customer_id}")
def customer_profile(customer_id: str):
    """Return a computed profile (lifetime value, transaction history) for one customer."""
    result = pipeline_runner.get_customer_profile(customer_id)
    if result["status"] == "not_found":
        raise HTTPException(status_code=404, detail=result["message"])
    return result


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8025)), reload=False)
