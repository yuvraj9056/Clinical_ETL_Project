from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def execute_scd1_merge(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    pk_col: str = "record_sk",
    hash_col: str = "_row_hash"
) -> None:
    """
    Performs an idempotent SCD Type 1 Delta MERGE (upsert).
    Only updates rows where the business attribute hash has changed.
    """
    delta_target = DeltaTable.forName(spark, target_table)

    (
        delta_target.alias("target")
        .merge(source_df.alias("source"), f"target.{pk_col} = source.{pk_col}")
        .whenMatchedUpdateAll(condition=f"target.{hash_col} != source.{hash_col}")
        .whenNotMatchedInsertAll()
        .execute()
    )


def execute_scd2_merge(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    business_keys: list,
    sk_col: str,
    batch_run_id: str
) -> None:
    """
    Performs an SCD Type 2 Delta MERGE on conformed dimensions (dim_study, dim_site, dim_subject):
      1. Expires active target rows whose tracked row_hash changed.
      2. Inserts both brand-new entities and new versions of changed entities.
    """
    delta_target = DeltaTable.forName(spark, target_table)
    target_current = delta_target.toDF().filter(F.col("is_current") == True)

    join_cond = [source_df[k] == target_current[k] for k in business_keys]

    # Identify rows that are either brand new OR have modified attributes
    staged_marked = (
        source_df.alias("src")
        .join(target_current.alias("tgt"), on=join_cond, how="left")
        .filter(F.col("tgt.row_hash").isNull() | (F.col("src.row_hash") != F.col("tgt.row_hash")))
    )
    staged_updates = staged_marked.select("src.*")
    # Keyed "close" rows must only be produced for entities that already exist in the
    # target: a keyed row for a brand-new entity matches nothing and would be inserted
    # as a duplicate current row by whenNotMatchedInsert.
    staged_close = staged_marked.filter(F.col("tgt.row_hash").isNotNull()).select("src.*")

    if staged_updates.isEmpty():
        return

    now_ts = F.current_timestamp()

    # Build merge dataframe:
    # Part 1: Rows with mergeKey = business_key (will match & close existing active row)
    # Part 2: Rows with mergeKey = NULL (will force INSERT of the new active version)
    key_concat = F.concat_ws("||", *[F.col(k) for k in business_keys])

    rows_to_close = staged_close.withColumn("_merge_key", key_concat)
    rows_to_insert = (
        staged_updates
        .withColumn("_merge_key", F.lit(None).cast("string"))
        .withColumn("effective_from", now_ts)
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("_batch_run_id", F.lit(batch_run_id))
        .withColumn(sk_col, F.sha2(F.concat_ws("||", key_concat, F.col("effective_from").cast("string")), 256))
    )

    # Align schema of rows_to_close with rows_to_insert before union
    rows_to_close_aligned = (
        rows_to_close
        .withColumn("effective_from", now_ts)
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
        .withColumn("_batch_run_id", F.lit(batch_run_id))
        .withColumn(sk_col, F.lit(""))
        .select(rows_to_insert.columns)
    )

    merge_payload = rows_to_close_aligned.unionByName(rows_to_insert)

    target_key_expr = "concat_ws('||', " + ", ".join([f"target.{k}" for k in business_keys]) + ")"

    (
        delta_target.alias("target")
        .merge(
            merge_payload.alias("source"),
            f"{target_key_expr} = source._merge_key AND target.is_current = true"
        )
        .whenMatchedUpdate(
            condition="target.row_hash != source.row_hash",
            set={
                "effective_to": "source.effective_from",
                "is_current": "false",
                "_batch_run_id": "source._batch_run_id"
            }
        )
        .whenNotMatchedInsert(
            values={col: f"source.{col}" for col in rows_to_insert.columns if col != "_merge_key"}
        )
        .execute()
    )