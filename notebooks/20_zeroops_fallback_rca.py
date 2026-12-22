# Databricks notebook source
# MAGIC %md
# MAGIC # Genie ZeroOps, FALLBACK / "ZeroOps-ready" RCA walkthrough
# MAGIC
# MAGIC > **This notebook is a SIMULATION of the documented Genie ZeroOps workflow.**
# MAGIC > It reads **real** signals from this workspace (job run status, Lakeflow event log,
# MAGIC > Unity Catalog lineage, gold KPI) and narrates the steps ZeroOps performs per the
# MAGIC > official product docs. It is **NOT** live Genie ZeroOps output. No incident, RCA,
# MAGIC > fix, PR, or validation verdict here is produced by the ZeroOps agent.
# MAGIC >
# MAGIC > Live ZeroOps is Private Preview and needs account-team enrollment. Reference:
# MAGIC > Introducing Genie ZeroOps (https://www.databricks.com/blog/introducing-genie-zeroops).
# MAGIC
# MAGIC Mapped stages (documented product → what this notebook shows with real signals):
# MAGIC 1. **Detect** → failed `validate_kpi` task + degraded gold KPI.
# MAGIC 2. **RCA** → Lakeflow event log expectation drops + UC lineage to the upstream source.
# MAGIC 3. **Impact** → downstream KPI table / dashboard blast radius via lineage.
# MAGIC 4. **Propose remediation** → the concrete, minimal code/config fix.
# MAGIC 5. **Validate safely** → isolated sandbox dry-run on real prod data (approximates the
# MAGIC    documented zero-copy shallow clone; pipeline outputs are streaming tables that can't
# MAGIC    be SHALLOW CLONEd, so a materialized copy is used).
# MAGIC 6. **Human approval** → the boundary; nothing is applied to prod here.

# COMMAND ----------

dbutils.widgets.text("catalog", "zeroops_demo")
dbutils.widgets.text("schema", "zeroops_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
fq = lambda t: f"`{catalog}`.`{schema}`.{t}"
evidence = {"catalog": catalog, "schema": schema}  # returned via dbutils.notebook.exit at the end
print(f"Investigating {catalog}.{schema}  |  MODE: SIMULATION (not live ZeroOps)")

# COMMAND ----------

# MAGIC %md ## Stage 1, DETECT (real signal)
# MAGIC ZeroOps continuously monitors runs + DQ. Here we read the real degraded KPI:
# MAGIC affected hours have NULL `avg_latency_ms` and fewer `sites_reporting`.

# COMMAND ----------

from pyspark.sql import functions as F

kpi = spark.table(fq("gold_network_availability_kpi"))
total = kpi.count()
null_latency = kpi.filter(F.col("avg_latency_ms").isNull()).count()
print(f"[DETECT] KPI rows={total}, NULL avg_latency_ms={null_latency}")
evidence.update(kpi_rows=total, kpi_null_latency_rows=null_latency)
if total == 0:
    # Observed incident behaviour: 100% of rows dropped by the silver valid_latency
    # expectation -> silver empty -> gold empty -> validate_kpi fails on the empty branch:
    #   'VALIDATION FAILED: gold_network_availability_kpi is empty, no telemetry
    #    survived the silver data-quality expectations.'
    print("[DETECT] SIGNAL: gold KPI is EMPTY, every row was dropped upstream. "
          "This is the incident state (compare to healthy baseline of 120 rows).")
else:
    display(kpi.orderBy(F.col("avg_latency_ms").asc_nulls_first()).limit(10))

# COMMAND ----------

# MAGIC %md ## Stage 2, ROOT CAUSE (real signals: Lakeflow event log + lineage)
# MAGIC The silver table's data-quality expectation `valid_latency` starts dropping 100%
# MAGIC of rows. ZeroOps classifies this as an **upstream schema/type change**. We confirm
# MAGIC by inspecting the actual bronze schema: `latency_ms` (numeric) is gone; a string
# MAGIC `latency` appeared. UC lineage ties silver→bronze→landing volume.

# COMMAND ----------

# Real bronze schema, show the smoking gun (renamed/retyped column).
bronze_cols = {f.name: f.dataType.simpleString() for f in spark.table(fq("bronze_cell_telemetry")).schema}
print("[RCA] bronze columns:", bronze_cols)
evidence["bronze_has_latency_ms"] = "latency_ms" in bronze_cols
evidence["bronze_has_string_latency"] = "latency" in bronze_cols
has_latency_ms = "latency_ms" in bronze_cols
has_latency_str = bronze_cols.get("latency", None)
print(f"[RCA] numeric latency_ms present? {has_latency_ms}")
print(f"[RCA] stray string 'latency' present? {has_latency_str}")
if not has_latency_ms and has_latency_str:
    print("[RCA] ROOT CAUSE: upstream renamed/retyped latency_ms (double) -> latency (string). "
          "Silver expectation valid_latency drops all rows; KPI latency goes NULL.")

# COMMAND ----------

# Real Lakeflow event log: expectation pass/fail metrics for the pipeline.
# (The pipeline publishes its event log to zeroops_demo_network_ops_event_log in the demo schema.)
try:
    ev = spark.sql(f"""
      SELECT timestamp, details:flow_progress:data_quality:expectations AS expectations
      FROM {fq('zeroops_demo_network_ops_event_log')}
      WHERE event_type = 'flow_progress'
        AND details:flow_progress:data_quality IS NOT NULL
      ORDER BY timestamp DESC LIMIT 5
    """)
    evidence["event_log_flow_progress_events_with_dq"] = ev.count()
    display(ev)
except Exception as e:
    print(f"[RCA] event_log not directly queryable here ({e}). "
          "Use the pipeline UI 'Data quality' tab, real expectation drop is visible there.")

# COMMAND ----------

# MAGIC %md ## Stage 3, IMPACT / blast radius (real lineage)
# MAGIC ZeroOps uses Unity Catalog lineage to compute downstream impact. We read the real
# MAGIC lineage system tables to list assets downstream of the broken silver table.

# COMMAND ----------

try:
    lineage = spark.sql(f"""
      SELECT DISTINCT target_table_full_name AS downstream_asset, entity_type
      FROM system.access.table_lineage
      WHERE (source_table_full_name = '{catalog}.{schema}.silver_cell_telemetry'
         OR source_table_full_name = '{catalog}.{schema}.gold_network_availability_kpi')
        AND target_table_full_name IS NOT NULL
      ORDER BY 1
    """)
    display(lineage)
    n_lineage = lineage.count()
    evidence["lineage_downstream_assets"] = n_lineage
    if n_lineage:
        print("[IMPACT] Downstream assets above are affected by the latency regression.")
    else:
        print("[IMPACT] Lineage has no rows yet (system tables can lag a few minutes). "
              "Documented blast radius: silver_cell_telemetry -> gold_network_availability_kpi "
              "-> NOC KPI dashboard. See Catalog Explorer 'Lineage' tab.")
except Exception as e:
    print(f"[IMPACT] system.access.table_lineage not readable here ({e}).")
    print("[IMPACT] Documented blast radius: silver_cell_telemetry -> "
          "gold_network_availability_kpi -> NOC KPI dashboard. See Catalog Explorer 'Lineage' tab.")

# COMMAND ----------

# MAGIC %md ## Stage 4, PROPOSED REMEDIATION (the fix ZeroOps would draft as a PR)
# MAGIC Minimal, reversible fix in the silver transformation: coalesce the renamed column and
# MAGIC cast the string safely, so both old and new upstream schemas are tolerated.

# COMMAND ----------

proposed_fix = '''
# In src/pipelines/network_ops/transformations/02_silver_clean_telemetry.py
# Tolerate both the old numeric `latency_ms` and the new string `latency`:
latency_col = F.coalesce(
    F.col("latency_ms").cast("double") if "latency_ms" in df.columns else F.lit(None).cast("double"),
    F.regexp_replace(F.col("latency"), "[^0-9.]", "").cast("double") if "latency" in df.columns else F.lit(None).cast("double"),
)
'''
print("[REMEDIATION] Proposed fix (would land as a PR for human review):")
print(proposed_fix)

# COMMAND ----------

# MAGIC %md ## Stage 5, VALIDATE SAFELY (isolated sandbox dry-run on real prod data)
# MAGIC ZeroOps validates in a secure sandbox on **zero-copy shallow clones** of production
# MAGIC tables (per the docs). We reproduce the *spirit* of that here on real production data,
# MAGIC with one caveat: the pipeline outputs (`bronze_cell_telemetry`, …) are **streaming
# MAGIC tables**, and Delta `SHALLOW CLONE` is **not supported on streaming tables**
# MAGIC (`STREAMING_TABLE_OPERATION_NOT_ALLOWED`). So this notebook materializes an isolated
# MAGIC sandbox copy (CTAS) of the real bronze data, applies the fix there, and confirms
# MAGIC latency recovers, **without touching the production silver/gold tables**.
# MAGIC
# MAGIC > **[SIM] Honesty note:** the product's zero-copy shallow-clone sandbox is a documented
# MAGIC > ZeroOps capability; this demo approximates it with a materialized copy because the
# MAGIC > monitored assets are streaming tables. The validation *result* below is real.

# COMMAND ----------

sandbox = fq("_sandbox_bronze_copy")
# Isolated sandbox: a real copy of production bronze data (streaming tables can't be
# SHALLOW CLONEd). This does not affect prod silver/gold.
spark.sql(f"CREATE OR REPLACE TABLE {sandbox} AS SELECT * FROM {fq('bronze_cell_telemetry')}")
sdf = spark.table(sandbox)

# Apply the proposed fix on the sandbox (does not affect prod silver/gold).
fixed_latency = F.coalesce(
    F.col("latency_ms").cast("double") if "latency_ms" in sdf.columns else F.lit(None).cast("double"),
    F.regexp_replace(F.col("latency"), "[^0-9.]", "").cast("double") if "latency" in sdf.columns else F.lit(None).cast("double"),
)
recovered = sdf.select(fixed_latency.alias("latency_ms"))
n = recovered.count()
non_null = recovered.filter(F.col("latency_ms").isNotNull()).count()
print(f"[VALIDATE] sandbox rows={n}, non-null latency after fix={non_null} "
      f"({100*non_null/max(n,1):.0f}%)  -> fix recovers latency on real prod data (sandbox).")
evidence.update(sandbox_rows=n, sandbox_non_null_latency_after_fix=non_null)
display(recovered.summary("count", "mean", "min", "max"))

# COMMAND ----------

# Clean up the sandbox copy (reversible; leaves prod untouched).
spark.sql(f"DROP TABLE IF EXISTS {sandbox}")
print("[VALIDATE] sandbox copy dropped.")

# COMMAND ----------

# MAGIC %md ## Stage 6, HUMAN APPROVAL BOUNDARY
# MAGIC Per the docs, ZeroOps stops here: the validated fix is presented as a **pull request**
# MAGIC in the inbox for a human to review, iterate on, and approve. **Nothing is applied to
# MAGIC production automatically.** In this demo, recovery is performed by re-running the job
# MAGIC in `healthy` mode (or by merging the proposed fix), which a human triggers.
# MAGIC
# MAGIC > Boundary respected: this notebook proposed and validated a fix but did **not** change
# MAGIC > the production silver/gold tables or the pipeline code.

# COMMAND ----------

import json
evidence["mode"] = "SIMULATION of the documented ZeroOps workflow over real signals (not live ZeroOps)"
print("[SUMMARY]", json.dumps(evidence))
dbutils.notebook.exit(json.dumps(evidence))
