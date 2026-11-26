import json
import uuid
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType


def get_batch_run_id(dbutils=None) -> str:
    """Extracts Databricks Workflow Job Run ID if available, otherwise generates a manual UUID."""
    if dbutils:
        try:
            ctx = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
            job_run_id = ctx.get("tags", {}).get("multitaskParentRunId") or ctx.get("tags", {}).get("runId")
            if job_run_id:
                return str(job_run_id)
        except Exception:
            pass
    return f"manual_{uuid.uuid4().hex[:12]}"


def get_latest_delta_version(spark: SparkSession, table_name: str) -> int:
    """Fetches the latest committed Delta version for snapshot reproducibility."""
    try:
        return spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").collect()[0]["version"]
    except Exception:
        return -1


def log_pipeline_run(
    spark: SparkSession,
    run_id: str,
    config_id: str,
    layer: str,
    status: str,
    started_at: datetime,
    records_read: int = 0,
    records_written: int = 0,
    records_quarantined: int = 0,
    target_table: str = None,
    error_message: str = None
) -> None:
    """Appends an immutable execution audit record into metadata.pipeline_runs."""
    delta_version = get_latest_delta_version(spark, target_table) if target_table and status != "FAILED" else None

    schema = StructType([
        StructField("run_id", StringType(), False),
        StructField("config_id", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("status", StringType(), False),
        StructField("records_read", LongType(), True),
        StructField("records_written", LongType(), True),
        StructField("records_quarantined", LongType(), True),
        StructField("target_delta_version", LongType(), True),
        StructField("error_message", StringType(), True),
        StructField("started_at", TimestampType(), False),
        StructField("ended_at", TimestampType(), True),
    ])

    row = [(
        run_id,
        config_id,
        layer,
        status,
        int(records_read),
        int(records_written),
        int(records_quarantined),
        int(delta_version) if delta_version is not None else None,
        error_message[:2000] if error_message else None,
        started_at,
        datetime.now(timezone.utc)
    )]

    spark.createDataFrame(row, schema=schema).write.format("delta").mode("append").saveAsTable(
        "clinical_lakehouse.metadata.pipeline_runs"
    )