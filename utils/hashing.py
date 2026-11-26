from pyspark.sql import DataFrame
from pyspark.sql import functions as F

#hashing used sha2-256 (Secure Hash Algorithm 2)
def add_surrogate_key(df: DataFrame, key_cols: list, target_col: str = "record_sk") -> DataFrame:
    """
    Generates a deterministic SHA-256 surrogate key from natural business keys.
    Null values are coalesced to empty string so hashes remain deterministic.
    """
    normalized_cols = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("")) for c in key_cols]
    return df.withColumn(target_col, F.sha2(F.concat_ws("||", *normalized_cols), 256))


def add_row_hash(df: DataFrame, tracked_cols: list, target_col: str = "_row_hash") -> DataFrame:
    """
    Generates a SHA-256 hash across all tracked attributes to detect row-level changes
    for SCD Type 1 updates and SCD Type 2 version creation.
    """
    normalized_cols = [F.coalesce(F.trim(F.col(c).cast("string")), F.lit("NULL")) for c in tracked_cols]
    return df.withColumn(target_col, F.sha2(F.concat_ws("||", *normalized_cols), 256))