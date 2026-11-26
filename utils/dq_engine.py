from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def evaluate_dq_and_quarantine(
    spark: SparkSession,
    df: DataFrame,
    source_system: str,
    domain: str,
    batch_run_id: str,
    check_subject_fk: bool = True,
    quarantine_table: str = "clinical_lakehouse.silver.quarantine_records"
) -> tuple[DataFrame, int]:
    """
    Evaluates:
      1. Referential Integrity against silver.dim_subject (if check_subject_fk=True)
      2. Active SQL rules from metadata.dq_rules for this domain
    Routes failing rows to quarantine_records and returns (valid_df, quarantined_count).
    """
    failure_reasons = []

    # 1. Referential Integrity Check against dim_subject
    if check_subject_fk:
        valid_subjects = (
            spark.table("clinical_lakehouse.silver.dim_subject")
            .filter(F.col("is_current") == True)
            .select(F.col("usubjid").alias("_valid_usubjid"))
            .distinct()
        )
        df = df.join(valid_subjects, df["usubjid"] == valid_subjects["_valid_usubjid"], how="left")
        failure_reasons.append(
            F.when(F.col("_valid_usubjid").isNull(), F.lit("FK_DIM_SUBJECT: USUBJID not found in dim_subject"))
        )


    # 2. Load Dynamic Rules from metadata.dq_rules
    rules = (
        spark.table("clinical_lakehouse.metadata.dq_rules")
        .filter(
            (F.col("is_active") == True) &
            (F.upper(F.col("severity")) == "QUARANTINE") &
            (F.upper(F.col("domain")).isin([domain.upper(), "ALL"]))
        )
        .collect()
    )

    for r in rules:
        rule_id = r["rule_id"]
        rule_name = r["rule_name"]
        expr_sql = r["rule_expression"]
        failure_reasons.append(
            F.when(~F.expr(expr_sql) | F.expr(expr_sql).isNull(), F.lit(f"{rule_id}: {rule_name}"))
        )

    if not failure_reasons:
        return df, 0

    # Combine all failure reasons into a single array
    df_evaluated = df.withColumn("_failures", F.array_compact(F.array(*failure_reasons)))
    # Drop the FK helper column now that _failures is materialized (the FK reason references it)
    df_evaluated = df_evaluated.drop("_valid_usubjid")

    invalid_df = df_evaluated.filter(F.size(F.col("_failures")) > 0)
    valid_df = df_evaluated.filter(F.size(F.col("_failures")) == 0).drop("_failures")

    quarantined_count = invalid_df.count()

    if quarantined_count > 0:
        data_cols = [c for c in df.columns if c != "_valid_usubjid"]
        quarantine_payload = invalid_df.select(
            F.expr("uuid()").alias("quarantine_id"),
            F.lit(source_system.upper()).alias("source_system"),
            F.lit(domain.upper()).alias("domain"),
            F.element_at(F.split(F.col("_failures")[0], ":"), 1).alias("failed_rule_id"),
            F.concat_ws("; ", F.col("_failures")).alias("failure_reason"),
            F.to_json(F.struct(*data_cols)).alias("raw_payload"),
            F.current_timestamp().alias("quarantined_at"),
            F.lit(batch_run_id).alias("_batch_run_id")
        )
        quarantine_payload.write.format("delta").mode("append").saveAsTable(quarantine_table)

    return valid_df, quarantined_count