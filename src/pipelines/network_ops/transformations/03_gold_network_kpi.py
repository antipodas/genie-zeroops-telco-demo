"""
Gold: hourly network-operations KPI table consumed by the operations dashboard.

Aggregates silver telemetry into the KPI that the NOC (network operations centre) watches:
network availability %, average latency, packet loss, and active users per region per hour.

When the incident is active, silver drops the bad-latency rows, so `avg_latency_ms` goes
NULL and `sites_reporting` collapses for affected hours, the downstream business impact
that ZeroOps (or the fallback RCA) ties back to the upstream schema change via lineage.
"""

import dlt
from pyspark.sql import functions as F


@dlt.table(
    name="gold_network_availability_kpi",
    comment="Hourly network-operations KPI per region (NOC dashboard source). 100% synthetic.",
    table_properties={"quality": "gold", "demo": "telco_network_operations_demo"},
)
def gold_network_availability_kpi():
    silver = dlt.read("silver_cell_telemetry")
    return (
        silver.withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
        .groupBy("event_hour", "region")
        .agg(
            F.round(F.avg("availability_pct"), 3).alias("avg_availability_pct"),
            F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
            F.round(F.avg("packet_loss_pct"), 3).alias("avg_packet_loss_pct"),
            F.round(F.avg("throughput_mbps"), 1).alias("avg_throughput_mbps"),
            F.sum("active_users").alias("total_active_users"),
            F.countDistinct("site_id").alias("sites_reporting"),
        )
        .orderBy("event_hour", "region")
    )
