import os
import yaml
from pyspark.sql import SparkSession


def load_yaml_config(filename: str) -> dict:
    """Loads a YAML file from the ../config/ directory relative to utils/."""
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    config_path = os.path.join(base_dir, "config", filename)
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def get_active_pipeline_configs(spark: SparkSession, source_system: str = None) -> list:
    """Fetches active ingestion configurations from metadata.pipeline_config."""
    query = "SELECT * FROM clinical_lakehouse.metadata.pipeline_config WHERE is_active = true"
    if source_system:
        query += f" AND upper(source_system) = '{source_system.upper()}'"
    return [row.asDict() for row in spark.sql(query).collect()]