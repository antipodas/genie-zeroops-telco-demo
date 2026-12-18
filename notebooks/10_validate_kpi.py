# Databricks notebook source
# MAGIC %md
# MAGIC # ZeroOps demo, KPI validation gate
# MAGIC
# MAGIC Deterministic data-quality gate on the gold KPI table. In healthy mode it passes.
# MAGIC When the controlled incident is active, `avg_latency_ms` is NULL for affected hours
# MAGIC and this task **fails**, producing the job-run failure + error message that
# MAGIC Genie ZeroOps (or the fallback RCA) detects and investigates.

# COMMAND ----------

dbutils.widgets.text("catalog", "viewo")
dbutils.widgets.text("schema", "telco_network_operations_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
kpi = f"`{catalog}`.`{schema}`.gold_network_availability_kpi"

# COMMAND ----------

from pyspark.sql import functions as F

df = spark.table(kpi)
total = df.count()
null_latency = df.filter(F.col("avg_latency_ms").isNull()).count()
print(f"KPI rows: {total}, rows with NULL avg_latency_ms: {null_latency}")

# COMMAND ----------

# The gate: latency KPI must be populated. Fails loudly on the incident.
if total == 0:
    raise Exception("VALIDATION FAILED: gold_network_availability_kpi is empty, "
                    "no telemetry survived the silver data-quality expectations.")
if null_latency > 0:
    raise Exception(
        f"VALIDATION FAILED: {null_latency}/{total} KPI rows have NULL avg_latency_ms. "
        "Upstream latency values did not reach silver. Likely an upstream schema/type "
        "change on the latency field (expected numeric `latency_ms`)."
    )
print("VALIDATION PASSED: network availability KPI is healthy.")
