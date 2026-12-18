# Databricks notebook source
# MAGIC %md
# MAGIC # ZeroOps demo, cleanup
# MAGIC
# MAGIC Drops ONLY the demo schema created by this project. Reversible and scoped, # MAGIC touches nothing outside `<catalog>.<schema>`. The DAB resources (pipeline, job,
# MAGIC dashboard) are removed separately with `databricks bundle destroy`.

# COMMAND ----------

dbutils.widgets.text("catalog", "viewo")
dbutils.widgets.text("schema", "telco_network_operations_demo")
dbutils.widgets.dropdown("confirm", "no", ["no", "yes"])

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
confirm = dbutils.widgets.get("confirm")

full_schema = f"`{catalog}`.`{schema}`"

if confirm != "yes":
    raise Exception(
        f"Refusing to drop {full_schema}. Set the 'confirm' widget to 'yes' to proceed."
    )

# COMMAND ----------

print(f"Dropping demo schema {full_schema} (CASCADE) ...")
spark.sql(f"DROP SCHEMA IF EXISTS {full_schema} CASCADE")
print("Done. Run `databricks bundle destroy -t zeroops_demo --profile DEFAULT` "
      "to remove the pipeline/job/dashboard.")
