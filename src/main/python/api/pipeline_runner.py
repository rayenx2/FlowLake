"""
Lightweight ETL pipeline runner for FlowLake.

Runs the same extract -> transform -> validate -> load logic described by the
original Scala BatchETLJob, implemented with pandas so it can run anywhere
without a JVM/Spark cluster (used by the API and the demo). The original
Scala/PySpark jobs under src/main/scala and src/main/python remain available
for real cluster execution via SparkJobRunner.

Author: Rayen Lassoued
"""

import json
import logging
import random
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from data_quality_checks import DataQualityChecker

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parents[4]  # repo root (api -> python -> main -> src -> repo root)
RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed" / "transactions_detail"
REPORTS_DIR = BASE_DIR / "data" / "reports"

CATEGORIES = ["Electronics", "Groceries", "Apparel", "Home & Garden", "Sports", "Books"]
COUNTRIES = ["DE", "FR", "BE", "NL", "ES", "IT", "CH"]


@dataclass
class PipelineRunResult:
    run_id: str
    started_at: str
    finished_at: str
    duration_seconds: float
    input_records: int
    output_records: int
    quality_summary: Dict[str, Any]
    output_path: str


@dataclass
class PipelineState:
    last_run: Optional[PipelineRunResult] = None
    run_history: List[PipelineRunResult] = field(default_factory=list)
    total_runs: int = 0
    total_records_processed: int = 0


# In-memory state (process-local; sufficient for portfolio demo)
STATE = PipelineState()


def generate_synthetic_transactions(n: int = 5000, seed: Optional[int] = None) -> pd.DataFrame:
    """Generate synthetic transaction records mirroring the original schema."""
    rng = random.Random(seed)
    now = datetime.utcnow()

    records = []
    for i in range(n):
        amount = round(rng.uniform(1.0, 999.99), 2)
        quantity = rng.randint(1, 10)
        ts = now - timedelta(minutes=rng.randint(0, 60 * 24 * 7))
        records.append(
            {
                "transactionId": str(uuid.uuid4()),
                "customerId": f"CUST-{rng.randint(1, 500):05d}",
                "productId": f"PROD-{rng.randint(1, 200):04d}",
                "amount": amount,
                "quantity": quantity,
                "timestamp": int(ts.timestamp() * 1000),
                "country": rng.choice(COUNTRIES),
                "category": rng.choice(CATEGORIES),
            }
        )

    # Inject a small percentage of nulls/duplicates so quality checks have signal
    df = pd.DataFrame(records)
    null_idx = df.sample(frac=0.01, random_state=seed).index
    df.loc[null_idx, "customerId"] = None

    dup_rows = df.sample(frac=0.005, random_state=seed)
    df = pd.concat([df, dup_rows], ignore_index=True)

    return df


def extract(input_path: Path, n_records: int = 5000) -> pd.DataFrame:
    """Extract data — generates synthetic data if no parquet input exists."""
    parquet_files = list(input_path.glob("*.parquet")) if input_path.exists() else []

    if parquet_files:
        logger.info("Extracting data from %d parquet file(s) at %s", len(parquet_files), input_path)
        return pd.concat([pd.read_parquet(f) for f in parquet_files], ignore_index=True)

    logger.info("No input data found at %s — generating %d synthetic transactions", input_path, n_records)
    return generate_synthetic_transactions(n=n_records)


def transform(df: pd.DataFrame) -> pd.DataFrame:
    """Apply the same derived-column logic as the original Scala BatchETLJob."""
    logger.info("Applying transformations to %d rows", len(df))

    out = df.copy()
    out["total_amount"] = out["amount"] * out["quantity"]
    out["date"] = pd.to_datetime(out["timestamp"], unit="ms").dt.date
    out["year"] = pd.to_datetime(out["timestamp"], unit="ms").dt.year
    out["month"] = pd.to_datetime(out["timestamp"], unit="ms").dt.month

    # Same filters as BatchETLJob.transform(): anonymous/guest-checkout rows
    # (no customerId) are out of scope for customer analytics, same as rows
    # missing a transactionId or with non-positive amount/quantity.
    out = out[
        out["transactionId"].notna()
        & out["customerId"].notna()
        & (out["amount"] > 0)
        & (out["quantity"] > 0)
    ]

    return out


def run_quality_checks(df: pd.DataFrame) -> Dict[str, Any]:
    """Run the existing DataQualityChecker logic (pandas-compatible subset)."""
    checker = DataQualityChecker()

    from data_quality_checks import QualityCheckResult

    # completeness
    required_columns = ["transactionId", "customerId", "amount"]
    missing = set(required_columns) - set(df.columns)

    completeness_passed = len(missing) == 0
    checker.results.append(
        QualityCheckResult(
            check_name="completeness_check",
            passed=completeness_passed,
            message=("All required columns present" if completeness_passed
                     else f"Missing columns: {', '.join(missing)}"),
        )
    )

    # null percentage
    total = len(df)
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        null_pct = null_count / total if total > 0 else 0
        passed = null_pct <= 0.05
        checker.results.append(
            QualityCheckResult(
                check_name=f"null_check_{col}",
                passed=passed,
                message=f"Column '{col}' null percentage: {null_pct:.2%} (threshold: 5.00%)",
                metric_value=null_pct,
                threshold=0.05,
            )
        )

    # duplicate percentage
    distinct = len(df.drop_duplicates())
    dup_pct = (total - distinct) / total if total > 0 else 0
    checker.results.append(
        QualityCheckResult(
            check_name="duplicate_check",
            passed=dup_pct <= 0.01,
            message=f"Duplicate percentage: {dup_pct:.2%} (threshold: 1.00%)",
            metric_value=dup_pct,
            threshold=0.01,
        )
    )

    # record count
    checker.results.append(
        QualityCheckResult(
            check_name="record_count_check",
            passed=total >= 1,
            message=f"Record count: {total} (minimum: 1)",
            metric_value=float(total),
            threshold=1.0,
        )
    )

    return checker.get_summary()


def load(df: pd.DataFrame, output_path: Path) -> int:
    """Write transformed data to disk (parquet, mimicking the Delta Lake output path)."""
    output_path.mkdir(parents=True, exist_ok=True)
    file_path = output_path / "part-00000.parquet"
    df.to_parquet(file_path, index=False)
    logger.info("Wrote %d rows to %s", len(df), file_path)
    return len(df)


def run_pipeline(n_records: int = 5000) -> PipelineRunResult:
    """Execute the full extract -> transform -> validate -> load pipeline."""
    run_id = str(uuid.uuid4())[:8]
    started = datetime.utcnow()
    t0 = time.perf_counter()

    raw_df = extract(RAW_DIR, n_records=n_records)
    transformed_df = transform(raw_df)
    quality_summary = run_quality_checks(transformed_df)
    written = load(transformed_df, PROCESSED_DIR)

    finished = datetime.utcnow()
    duration = time.perf_counter() - t0

    result = PipelineRunResult(
        run_id=run_id,
        started_at=started.isoformat() + "Z",
        finished_at=finished.isoformat() + "Z",
        duration_seconds=round(duration, 4),
        input_records=len(raw_df),
        output_records=written,
        quality_summary=quality_summary,
        output_path=str(PROCESSED_DIR),
    )

    STATE.last_run = result
    STATE.run_history.append(result)
    STATE.run_history = STATE.run_history[-20:]  # keep last 20
    STATE.total_runs += 1
    STATE.total_records_processed += written

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    with open(REPORTS_DIR / f"quality_report_{run_id}.json", "w") as f:
        json.dump(asdict(result), f, indent=2)

    return result


def get_status() -> Dict[str, Any]:
    """Return current pipeline status / last run info."""
    return {
        "total_runs": STATE.total_runs,
        "total_records_processed": STATE.total_records_processed,
        "last_run": asdict(STATE.last_run) if STATE.last_run else None,
    }


def get_metrics() -> Dict[str, Any]:
    """Return pipeline metrics for the /metrics endpoint."""
    history = STATE.run_history
    avg_duration = (
        sum(r.duration_seconds for r in history) / len(history) if history else 0.0
    )
    avg_pass_rate = (
        sum(r.quality_summary.get("success_rate", 0) for r in history) / len(history)
        if history
        else 0.0
    )

    return {
        "total_runs": STATE.total_runs,
        "total_records_processed": STATE.total_records_processed,
        "average_run_duration_seconds": round(avg_duration, 4),
        "average_quality_pass_rate": round(avg_pass_rate, 4),
        "recent_runs": [
            {
                "run_id": r.run_id,
                "finished_at": r.finished_at,
                "duration_seconds": r.duration_seconds,
                "output_records": r.output_records,
                "quality_pass_rate": r.quality_summary.get("success_rate", 0),
            }
            for r in history
        ],
    }


def get_latest_quality_report() -> Dict[str, Any]:
    """Return the latest data quality report summary."""
    if STATE.last_run is None:
        return {"status": "no_runs_yet", "message": "Run the pipeline first via POST /pipeline/run"}
    return STATE.last_run.quality_summary


def _dir_overview(path: Path) -> Dict[str, Any]:
    """Summarize a dataset directory: file count and total size in bytes."""
    if not path.exists():
        return {"path": str(path), "exists": False, "file_count": 0, "total_size_bytes": 0}

    files = [f for f in path.rglob("*") if f.is_file()]
    total_size = sum(f.stat().st_size for f in files)

    return {
        "path": str(path),
        "exists": True,
        "file_count": len(files),
        "total_size_bytes": total_size,
    }


def _load_processed_data() -> Optional[pd.DataFrame]:
    """Load the most recently written processed dataset, if any exists."""
    if not PROCESSED_DIR.exists():
        return None
    files = list(PROCESSED_DIR.glob("*.parquet"))
    if not files:
        return None
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def list_customers(limit: int = 20, search: Optional[str] = None) -> Dict[str, Any]:
    """List real customer IDs from the last processed run, ranked by lifetime value.

    Computed directly from the last run's actual output — not a fixed/static list —
    so the IDs shown always match data that genuinely exists on disk. If `search` is
    given, only customer IDs containing it (case-insensitive) are returned.
    """
    df = _load_processed_data()
    if df is None or df.empty:
        return {"status": "no_data", "message": "Run the pipeline first via POST /pipeline/run", "customers": []}

    df = df.dropna(subset=["customerId"])
    if search:
        df = df[df["customerId"].str.contains(search, case=False, na=False)]
        if df.empty:
            return {"status": "not_found", "message": f"No customers match '{search}'", "customers": []}

    grouped = (
        df.groupby("customerId")
        .agg(
            total_transactions=("transactionId", "count"),
            lifetime_value=("total_amount", "sum"),
            avg_transaction_value=("total_amount", "mean"),
            last_transaction_timestamp=("timestamp", "max"),
        )
        .reset_index()
        .sort_values("lifetime_value", ascending=False)
        .head(limit)
    )

    return {
        "status": "ok",
        "count": len(grouped),
        "customers": [
            {
                "customer_id": row.customerId,
                "total_transactions": int(row.total_transactions),
                "lifetime_value": round(float(row.lifetime_value), 2),
                "avg_transaction_value": round(float(row.avg_transaction_value), 2),
                "last_transaction_timestamp": int(row.last_transaction_timestamp),
            }
            for row in grouped.itertuples()
        ],
    }


def get_customer_profile(customer_id: str) -> Dict[str, Any]:
    """Compute a real customer profile from the last processed run's actual data.

    Same aggregation logic as BatchETLJob.enrich() in the Scala job (count,
    lifetime value, avg transaction value, most recent transaction) — derived
    on demand from real rows, not a canned/hardcoded record.
    """
    df = _load_processed_data()
    if df is None or df.empty:
        return {"status": "no_data", "message": "Run the pipeline first via POST /pipeline/run"}

    customer_rows = df[df["customerId"] == customer_id]
    if customer_rows.empty:
        return {"status": "not_found", "message": f"No transactions found for customer '{customer_id}'"}

    return {
        "status": "ok",
        "customer_id": customer_id,
        "total_transactions": int(len(customer_rows)),
        "lifetime_value": round(float(customer_rows["total_amount"].sum()), 2),
        "avg_transaction_value": round(float(customer_rows["total_amount"].mean()), 2),
        "last_transaction_timestamp": int(customer_rows["timestamp"].max()),
        "categories": sorted(customer_rows["category"].dropna().unique().tolist()),
        "countries": sorted(customer_rows["country"].dropna().unique().tolist()),
        "recent_transactions": [
            {
                "transaction_id": r.transactionId,
                "amount": round(float(r.amount), 2),
                "quantity": int(r.quantity),
                "total_amount": round(float(r.total_amount), 2),
                "timestamp": int(r.timestamp),
                "category": r.category,
                "country": r.country,
            }
            for r in customer_rows.sort_values("timestamp", ascending=False).head(10).itertuples()
        ],
    }


def get_analytics() -> Dict[str, Any]:
    """Compute real revenue/volume breakdowns by country and category from the
    last processed run — same groupby logic as BatchETLJob.aggregate() in the
    Scala job, just rolled up two ways for charting instead of by (country,
    category, year, month).
    """
    df = _load_processed_data()
    if df is None or df.empty:
        return {"status": "no_data", "message": "Run the pipeline first via POST /pipeline/run"}

    def _breakdown(column: str, limit: int) -> List[Dict[str, Any]]:
        grouped = (
            df.groupby(column)
            .agg(transaction_count=("transactionId", "count"), total_revenue=("total_amount", "sum"))
            .reset_index()
            .sort_values("total_revenue", ascending=False)
            .head(limit)
        )
        return [
            {
                "name": getattr(row, column),
                "transaction_count": int(row.transaction_count),
                "total_revenue": round(float(row.total_revenue), 2),
            }
            for row in grouped.itertuples()
        ]

    return {
        "status": "ok",
        "by_country": _breakdown("country", limit=10),
        "by_category": _breakdown("category", limit=10),
    }


def get_dataset_overview() -> Dict[str, Any]:
    """Return an overview of the pipeline's tracked dataset locations."""
    return {
        "raw": _dir_overview(RAW_DIR),
        "processed": _dir_overview(PROCESSED_DIR),
        "reports": _dir_overview(REPORTS_DIR),
    }
