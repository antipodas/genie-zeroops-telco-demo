# Genie ZeroOps: Network Operations Demo

A runnable Databricks demo of an incident in a telco network-operations pipeline, and
how the operational loop around it (detect, root-cause, assess impact, fix, validate,
recover) works with Unity Catalog, Lakeflow pipelines and jobs.

**Viewo Telecom is fictional and every dataset is synthetic.** The scenario uses that
fictional operator, and the demo does not reflect any real network, subscriber or operator system.

> **About ZeroOps.** Genie ZeroOps is a Databricks capability for operating data and AI
> workloads in production, and at the time of writing it is in Private Preview. This demo
> does not call the product. It builds the assets ZeroOps works with (jobs, pipelines, Unity
> Catalog tables, lineage, Lakeflow event logs and data-quality expectations), then runs a
> **fallback RCA walkthrough** whose steps are labelled as a simulation of the documented
> workflow. Nothing in the demo is presented as live ZeroOps output.

---

## 1. What it demonstrates

The contrast at the heart of ZeroOps:

| Traditional operations | Genie ZeroOps (documented workflow) |
|---|---|
| Alert, manual log inspection, manual lineage tracing, manual impact analysis, code fix, separate test, change approval | Detect, prioritise, investigate and find the root cause, assess impact, propose a remediation, validate safely, then a human reviews and approves |

The scenario: a nightly pipeline turns raw cell-site telemetry into an hourly
network-availability KPI for a NOC dashboard. An **upstream schema change** renames the
numeric `latency_ms` field to a string `latency`. The KPI silently degrades, and a
validation task fails. The demo shows that failure, traces it through lineage and
data-quality signals, assesses the impact, applies a fix, validates it on isolated data,
and recovers the pipeline, with a human approval step in the loop.

## 2. Prerequisites

- Databricks CLI v1.14.1 or later (`databricks --version`)
- A configured CLI profile (`databricks auth profiles` should show it as valid). This
  demo uses the profile `DEFAULT`.
- Unity Catalog access to a catalog you can create a schema in (the default is `viewo`,
  change it with the `catalog` variable in `databricks.yml`)
- A serverless SQL warehouse, set as `warehouse_id` in `databricks.yml`
- Permission to create a schema, a volume, a Lakeflow pipeline and a job

## 3. Architecture

```
generate_synthetic_telemetry.py ─┐
                                 ▼
        /Volumes/<catalog>/<schema>/landing   (JSON, Auto Loader)
                                 ▼
  bronze_cell_telemetry    schema-flexible, rescued columns
                                 ▼
  silver_cell_telemetry    typed; expectation valid_latency     ← incident breaks here
                                 ▼
  gold_network_availability_kpi   hourly KPI per region          ← KPI degrades here
                                 ▼
  validate_kpi task        fails on the incident  + NOC dashboard queries
```

- **Lakeflow Declarative Pipeline** `telco_network_operations_demo_pipeline`: bronze, silver
  and gold. Data-quality expectations sit on the silver layer, so bad rows are visible in
  the pipeline's data-quality tab and in its event log.
- **Lakeflow Job** `telco_network_operations_demo_job`: load the landing files, run the
  pipeline with a full refresh, then run a KPI validation gate that fails the run when the
  gold table is empty.
- **Unity Catalog**: everything lives in one isolated schema, so lineage and the RCA
  notebook can read the real assets.
- **Serverless compute** for the pipeline, the job and the SQL warehouse, so there is no
  cluster to size.

## 4. Deploy

Set `warehouse_id` in `databricks.yml` to your serverless warehouse ID (or pass it with
`--var warehouse_id=...`), then:

```bash
databricks bundle validate -t zeroops_demo --profile DEFAULT
databricks bundle deploy   -t zeroops_demo --profile DEFAULT
```

Or use the wrapper, which runs the same commands:

```bash
./run.sh deploy
```

## 5. Run it

**Healthy baseline:**

```bash
./run.sh healthy
```

**Inject the controlled incident** (deterministic and reversible). The `validate_kpi` task
fails and points at the upstream latency schema change:

```bash
./run.sh incident
```

**Walk through the RCA:** open `notebooks/20_zeroops_fallback_rca.py` in the deployed bundle
and run it. It reads the real signals (job runs, the pipeline event log, lineage and
expectation results) and narrates the documented ZeroOps steps as a simulation.

**Recover:**

```bash
./run.sh recover
```

## 6. What "working" looks like

- **Healthy:** `gold_network_availability_kpi` has 120 rows (5 regions × 24 hours), about
  99.5% availability, latency around 31 ms and 144 sites per region. The job succeeds.
- **Incident:** the silver `valid_latency` expectation drops every row, because `latency_ms`
  no longer exists upstream. The silver-to-gold step is empty, and `validate_kpi` fails with
  `VALIDATION FAILED: gold_network_availability_kpi is empty: no telemetry survived the
  silver data quality expectations.`
- **Recovery:** the healthy run restores the baseline KPI, and the job succeeds again.

Numbers come from the synthetic generator with a fixed seed, so they should match on every run.

## 7. Clean up

Cleanup is scoped to the demo schema and the bundle's own resources:

```bash
# 1. Run notebooks/99_cleanup.py with confirm=yes to drop the demo schema, then:
./run.sh destroy
```

## 8. Repository layout

```
run.sh                                 wrapper: deploy | healthy | incident | recover | destroy
databricks.yml                         bundle definition (target: zeroops_demo)
resources/*.yml                        pipeline and job definitions
src/generate_synthetic_telemetry.py    deterministic synthetic data generator
src/pipelines/network_ops/             bronze, silver and gold transformations
notebooks/00_setup_and_load.py         schema, volume, and landing of synthetic data
notebooks/10_validate_kpi.py           KPI validation gate (fails on the incident)
notebooks/20_zeroops_fallback_rca.py   RCA walkthrough (simulation of the documented workflow)
notebooks/99_cleanup.py                scoped cleanup
sql/kpi_dashboard_queries.sql          NOC dashboard queries
tests/test_generator.py                unit tests (deterministic output, incident shape)
docs/                                  technical explanation and known limitations
```

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| `bundle run` times out in the CLI | Serverless cold start. Run it again, or follow the run URL the CLI prints. |
| The pipeline cannot find data | Run `00_setup_and_load.py` first, so the JSON lands in the volume. |
| `event_log` is not queryable in the RCA notebook | Use the pipeline's Data quality tab. The notebook falls back to it. |
| The lineage system table is empty | Lineage can lag by a few minutes. Use the Lineage tab in Catalog Explorer. |
| Permission denied on the schema or volume | Check your Unity Catalog privileges on the catalog, or change the `catalog` variable. |

## 10. More detail

- [`docs/technical_explanation.md`](docs/technical_explanation.md): the product workflow, the
  demo's architecture, and what is and is not verified.
- [`docs/known_limitations.md`](docs/known_limitations.md): product availability limits and the
  claims this demo deliberately avoids.

Product claims are cited in the docs. The primary source is the Databricks blog post
[Introducing Genie ZeroOps](https://www.databricks.com/blog/introducing-genie-zeroops).
