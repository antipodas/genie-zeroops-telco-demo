# Databricks notebook source
# MAGIC %md
# MAGIC # ZeroOps demo, setup & synthetic data loader
# MAGIC
# MAGIC Creates the demo schema + landing volume in Unity Catalog and lands synthetic
# MAGIC cell-site telemetry. 100% synthetic; no real Viewo Telecom data.
# MAGIC
# MAGIC Parameters (job/notebook widgets):
# MAGIC - `catalog` (default `viewo`)
# MAGIC - `schema`  (default `telco_network_operations_demo`)
# MAGIC - `mode`    (`healthy` | `incident`), which telemetry to land
# MAGIC - `hours`   (default `24`)

# COMMAND ----------

dbutils.widgets.text("catalog", "viewo")
dbutils.widgets.text("schema", "telco_network_operations_demo")
dbutils.widgets.dropdown("mode", "healthy", ["healthy", "incident"])
dbutils.widgets.text("hours", "24")
# When 'yes' (default), clear the landing zone first so each mode is a clean, distinct
# state. This keeps the demo deterministic: healthy and incident data never co-mingle.
dbutils.widgets.dropdown("reset_landing", "yes", ["yes", "no"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
mode = dbutils.widgets.get("mode")
hours = int(dbutils.widgets.get("hours"))
reset_landing = dbutils.widgets.get("reset_landing")

full_schema = f"`{catalog}`.`{schema}`"
volume = f"{full_schema}.landing"
volume_path = f"/Volumes/{catalog}/{schema}/landing"

print(f"catalog={catalog} schema={schema} mode={mode} hours={hours}")

# COMMAND ----------

# Governed schema + landing volume (idempotent, reversible via cleanup notebook).
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {full_schema} "
          f"COMMENT 'Genie ZeroOps demo, synthetic telco network operations. 100% synthetic.'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {volume} "
          f"COMMENT 'Landing zone for synthetic cell-site telemetry.'")
print(f"Ready: {full_schema}, volume at {volume_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate + land synthetic telemetry
# MAGIC Uses the same deterministic generator as local runs (vendored inline so the
# MAGIC notebook is self-contained on the cluster).

# COMMAND ----------

import json, random
from datetime import datetime, timedelta, timezone

REGIONS = ["ES-MAD-CENTRO", "ES-BCN-NORTE", "ES-SEV-SUR", "ES-VAL-ESTE", "ES-BIL-NORTE"]
SITES_PER_REGION = 6


def _sites():
    for region in REGIONS:
        for i in range(1, SITES_PER_REGION + 1):
            yield region, f"{region}-CELL-{i:03d}"


def generate(mode, hours, seed=42):
    rng = random.Random(seed)
    start = datetime(2026, 9, 15, 0, 0, tzinfo=timezone.utc) - timedelta(hours=hours)
    rows = []
    for h in range(hours):
        ts = (start + timedelta(hours=h)).isoformat()
        for region, site in _sites():
            rec = {
                "event_ts": ts, "region": region, "site_id": site,
                "latency_ms": round(rng.uniform(18, 45), 1),
                "packet_loss_pct": round(rng.uniform(0.0, 0.8), 3),
                "throughput_mbps": round(rng.uniform(80, 950), 1),
                "active_users": rng.randint(50, 4000),
                "availability_pct": round(rng.uniform(99.0, 100.0), 3),
                "signal_quality_db": round(rng.uniform(-95, -60), 1),
            }
            if mode == "incident":
                v = rec.pop("latency_ms")
                if rng.random() < 0.15:
                    rec["latency"] = None
                else:
                    rec["latency"] = f"{v}" if rng.random() < 0.7 else f"{v}ms"
            rows.append(rec)
    return rows


# Clean, distinct state per mode: clear prior landing files so healthy/incident data
# never co-mingle in bronze (otherwise the regression is diluted by surviving rows).
if reset_landing == "yes":
    try:
        for f in dbutils.fs.ls(volume_path):
            dbutils.fs.rm(f.path)
        print(f"Reset landing zone {volume_path}")
    except Exception as e:
        print(f"Nothing to reset ({e})")

rows = generate(mode, hours)
# Land as a single JSON file per mode+timestamp so Auto Loader picks it up.
fname = f"{volume_path}/telemetry_{mode}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}.json"
dbutils.fs.put(fname, "\n".join(json.dumps(r) for r in rows), overwrite=True)
print(f"Landed {len(rows)} rows -> {fname}")

# COMMAND ----------

display(spark.read.json(volume_path).limit(5))
