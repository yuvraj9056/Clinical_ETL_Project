from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def parse_iso8601_partial_date(df: DataFrame, raw_col: str, parsed_col: str, imp_col: str) -> DataFrame:
    """
    Parses clinical ISO-8601 strings including partial dates:
      - 'YYYY-MM-DD' (or timestamp) -> exact date, imp_col = NULL
      - 'YYYY-MM'                   -> imputes day as '-01', imp_col = 'D'
      - 'YYYY'                      -> imputes month/day as '-01-01', imp_col = 'M'
    """
    clean_str = F.trim(F.col(raw_col))
    date_part = F.substring(clean_str, 1, 10)

    is_full = date_part.rlike(r"^\d{4}-\d{2}-\d{2}$")
    is_ym = clean_str.rlike(r"^\d{4}-\d{2}$")
    is_y = clean_str.rlike(r"^\d{4}$")

    imputed_str = (
        F.when(is_full, date_part)
         .when(is_ym, F.concat(clean_str, F.lit("-01")))
         .when(is_y, F.concat(clean_str, F.lit("-01-01")))
         .otherwise(F.lit(None))
    )

    imp_flag = (
        F.when(is_full, F.lit(None))
         .when(is_ym, F.lit("D"))
         .when(is_y, F.lit("M"))
         .otherwise(F.lit(None))
    )

    return (
        df.withColumn(parsed_col, F.to_date(imputed_str, "yyyy-MM-dd"))
          .withColumn(imp_col, imp_flag)
    )


def apply_terminology_mapping(
    spark: SparkSession,
    df: DataFrame,
    source_system: str,
    domain: str,
    variable: str,
    raw_col: str,
    target_col: str
) -> DataFrame:
    """Standardizes coded clinical values using metadata.ref_terminology."""
    ref_df = (
        spark.table("clinical_lakehouse.metadata.ref_terminology")
        .filter(
            (F.upper(F.col("source_system")) == source_system.upper()) &
            (F.upper(F.col("domain")).isin([domain.upper(), "ALL"])) &
            (F.upper(F.col("variable")) == variable.upper())
        )
        .select(
            F.lower(F.trim(F.col("raw_value"))).alias("_ref_raw"),
            F.col("standardized_value").alias("_ref_std")
        )
    )

    joined = df.join(
        F.broadcast(ref_df),
        F.lower(F.trim(F.col(raw_col))) == F.col("_ref_raw"),
        how="left"
    )

    return (
        joined.withColumn(target_col, F.coalesce(F.col("_ref_std"), F.upper(F.trim(F.col(raw_col)))))
              .drop("_ref_raw", "_ref_std")
    )


def derive_visit_from_study_day(df: DataFrame, day_col: str, visit_windows: list) -> DataFrame:
    """Assigns standardized visitnum and visit label from study day (Delta) for PRO-ACT."""
    visitnum_expr = F.lit(99.0)
    visit_expr = F.lit("UNSCHEDULED")

    for w in reversed(visit_windows):
        cond = (F.col(day_col) >= w["min_day"]) & (F.col(day_col) <= w["max_day"])
        visitnum_expr = F.when(cond, F.lit(float(w["visitnum"]))).otherwise(visitnum_expr)
        visit_expr = F.when(cond, F.lit(w["visit"])).otherwise(visit_expr)

    return (
        df.withColumn("visitnum", F.coalesce(F.col("visitnum"), visitnum_expr))
          .withColumn("visit", F.coalesce(F.col("visit"), visit_expr))
    )