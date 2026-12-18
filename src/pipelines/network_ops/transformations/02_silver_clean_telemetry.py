"""
Silver: cleaned, typed cell-site telemetry.

This is the transformation that the controlled incident breaks. It expects a numeric
`latency_ms` column. In healthy mode that column exists and casts cleanly. When the
upstream provider ships the regression (renames `latency_ms` -> `latency` as a STRING),
`latency_ms` arrives as NULL for every row, the expectation on latency starts dropping
records, and the downstream availability KPI degrades, the diagnosable signal.

Data-quality expectations here produce the observable DQ metrics ZeroOps and Lakeflow
event logs surface (records dropped, expectation pass rate).
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


@dlt.table(
    name="silver_cell_telemetry",
    comment="Cleaned, typed cell-site telemetry. 100% synthetic.",
    table_properties={"quality": "silver", "demo": "telco_network_operations_demo"},
)
@dlt.expect_or_drop("valid_latency", "latency_ms IS NOT NULL AND latency_ms >= 0")
@dlt.expect("plausible_availability", "availability_pct BETWEEN 0 AND 100")
def silver_cell_telemetry():
    df = dlt.read_stream("bronze_cell_telemetry")

    # The demo's single point of coupling: silver depends on a numeric latency_ms.
    # In healthy mode `latency_ms` is present. In incident mode it is absent (the
    # column was renamed to `latency`), so this resolves to NULL and the expectation
    # drops the rows -> visible DQ regression + downstream KPI impact.
    latency_col = (
        F.col("latency_ms").cast(DoubleType())
        if "latency_ms" in df.columns
        else F.lit(None).cast(DoubleType())
    )

    return (
        df.withColumn("latency_ms", latency_col)
        .select(
            F.to_timestamp("event_ts").alias("event_ts"),
            F.col("region"),
            F.col("site_id"),
            F.col("latency_ms"),
            F.col("packet_loss_pct").cast(DoubleType()).alias("packet_loss_pct"),
            F.col("throughput_mbps").cast(DoubleType()).alias("throughput_mbps"),
            F.col("active_users").cast("long").alias("active_users"),
            F.col("availability_pct").cast(DoubleType()).alias("availability_pct"),
            F.col("signal_quality_db").cast(DoubleType()).alias("signal_quality_db"),
        )
    )
