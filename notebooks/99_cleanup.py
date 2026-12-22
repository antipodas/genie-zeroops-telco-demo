# Databricks notebook source
# MAGIC %md
# MAGIC # Genie ZeroOps demo, cleanup
# MAGIC
# MAGIC Drops the demo schema `<catalog>.<schema>`, and ONLY if it carries the demo marker
# MAGIC comment that `00_setup_and_load.py` sets when it creates the schema. A schema that
# MAGIC exists without that marker is never dropped. Nothing outside `<catalog>.<schema>`
# MAGIC is touched, and the catalog itself is never dropped.
# MAGIC
# MAGIC This drop is permanent (tables, the landing volume and the event log go with it).
# MAGIC The pipeline, the job and the bundle folder are NOT touched here. Remove them with
# MAGIC `scripts/teardown.sh <profile>` (or `./run.sh destroy`), which also drops the schema,
# MAGIC checks that nothing is left, and lists anything that still bills.

# COMMAND ----------

dbutils.widgets.text("catalog", "zeroops_demo")
dbutils.widgets.text("schema", "zeroops_demo")
dbutils.widgets.dropdown("confirm", "no", ["no", "yes"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
confirm = dbutils.widgets.get("confirm")

full_schema = f"`{catalog}`.`{schema}`"
DEMO_MARKER = "Genie ZeroOps demo"

if confirm != "yes":
    raise Exception(
        f"Refusing to drop {full_schema}. Set the 'confirm' widget to 'yes' to proceed."
    )

# COMMAND ----------

# Ownership check: only drop a schema that this demo created (marker comment present).
if not spark.catalog.databaseExists(f"{catalog}.{schema}"):
    print(f"{full_schema} does not exist. Nothing to drop.")
    dbutils.notebook.exit("nothing to drop")

comment_rows = spark.sql(f"DESCRIBE SCHEMA EXTENDED {full_schema}").collect()
# DESCRIBE SCHEMA EXTENDED returns (item, value) pairs; read them positionally.
comment = next((str(r[1]) for r in comment_rows if str(r[0]) == "Comment"), "") or ""
if DEMO_MARKER not in comment:
    raise Exception(
        f"Refusing to drop {full_schema}: it does not carry the demo marker comment "
        f"('{DEMO_MARKER}'), so this demo did not create it."
    )

# COMMAND ----------

print(f"Dropping demo schema {full_schema} (CASCADE) ...")
spark.sql(f"DROP SCHEMA {full_schema} CASCADE")
print(f"Dropped {full_schema}. To remove the pipeline, the job and the bundle folder, run: scripts/teardown.sh <profile>")
