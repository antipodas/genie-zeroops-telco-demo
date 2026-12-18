"""
Bronze: raw cell-site telemetry for the Genie ZeroOps demo.

Reads newline-delimited JSON telemetry that the loader landed in the demo volume
and materializes it, as-is, into a bronze streaming table. Deliberately schema-flexible
(rescue mode) so that an upstream schema change is captured rather than silently dropped, this is what lets the downstream failure be diagnosable from lineage + data.

100% synthetic data. See src/generate_synthetic_telemetry.py.
"""

import dlt
from pyspark.sql import functions as F

# Source volume path is passed via pipeline configuration.
LANDING_PATH = spark.conf.get("landing_path")


@dlt.table(
    name="bronze_cell_telemetry",
    comment="Raw synthetic cell-site telemetry as landed (schema-flexible). 100% synthetic.",
    table_properties={"quality": "bronze", "demo": "telco_network_operations_demo"},
)
def bronze_cell_telemetry():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .load(LANDING_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
