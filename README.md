# Genie ZeroOps: Network Operations Demo

A runnable Databricks demo of an incident in a telco network-operations pipeline, and
how the operational loop around it (detect, root-cause, assess impact, fix, validate,
recover) works with Unity Catalog, Lakeflow pipelines and jobs.

**Viewo Telecom is fictional and every dataset is synthetic.** The scenario uses that
fictional operator, and the demo does not reflect any real network, subscriber or operator system.

> New to Databricks, or to network operations centers? Read the plain-English
> [walkthrough for beginners](docs/WALKTHROUGH_FOR_BEGINNERS.md) first. It explains each screen and each number.

> **About ZeroOps.** Genie ZeroOps is a Databricks capability for operating data and AI
> workloads in production, and at the time of writing it is in Private Preview. This demo
> does not call the product. It builds the assets ZeroOps works with (jobs, pipelines, Unity
> Catalog tables, lineage, Lakeflow event logs and data-quality expectations), then runs a
> **fallback RCA walkthrough** whose steps are labelled as a simulation of the documented
> workflow. Nothing in the demo is presented as live ZeroOps output. The demo creates no
> Genie space.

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

| Requirement | Notes |
|---|---|
| Databricks CLI | Verified with **v1.20.0** (`databricks --version`). Use a recent v1.x release; older CLIs may not support `bundle run --params`. |
| A CLI profile for your workspace | Created in step 4.1. `databricks auth profiles` must show it as valid. |
| Serverless compute | Serverless jobs and Lakeflow pipelines must be enabled in the workspace. No cluster sizing is needed. |
| Unity Catalog | A dedicated catalog (for example `zeroops_demo`) where you can `CREATE SCHEMA` and `CREATE VOLUME`. The default is `zeroops_demo`. Set another with `BUNDLE_VAR_catalog`. The demo does not write to `main`. |
| Permissions | Create jobs, pipelines and schemas, as listed in [Before you deploy](#before-you-deploy-permissions-and-cost). |
| Optional | A SQL warehouse, only if you want to run `sql/kpi_dashboard_queries.sql` in the SQL editor. The job itself does not use one. System-table lineage (`system.access.table_lineage`) is optional, see troubleshooting. |

## Before you deploy: permissions and cost

**Permissions.** Deploy as a user with these rights on the workspace your CLI profile points to.

| Needed for | Permission | Why |
|---|---|---|
| Catalog | `USE CATALOG` and `CREATE SCHEMA` on the catalog (default `zeroops_demo`) | The bundle creates the schema `<catalog>.zeroops_demo` inside it. The catalog must already exist. The bundle never creates or drops it. |
| Landing files | `CREATE VOLUME` on the schema (you own the schema you create) | The landing volume holds the JSON reports. |
| Pipeline and job | Permission to create Lakeflow pipelines and jobs, with serverless compute enabled | Both run on serverless compute. No cluster and no SQL warehouse are used. |
| Bundle files | Write access to your home folder (`~/.bundle/...`) | `bundle deploy` copies the notebooks and source files there. |
| RCA lineage (optional) | Read on `system.access.table_lineage` | Only `20_zeroops_fallback_rca` reads it, and it continues without access. |
| Teardown | Ownership of what you deployed (schema, job, pipeline) | `scripts/teardown.sh` deletes objects as you. |

The bundle itself requests no admin rights. It does grant `CAN_VIEW` on the job and the pipeline to the
`users` group, so every workspace user can see them (not run or edit them). Change `resources/*.yml` if that is too broad.

**Cost.** The demo bills only while it runs.

- A healthy run is about 2.5 minutes of serverless compute (job plus pipeline). The incident run and the RCA
  notebook add a few minutes more. Section 7 has the observed numbers.
- Nothing bills while idle. The pipeline is triggered (`continuous: false`), the job has no schedule and no trigger,
  and the demo creates no SQL warehouse, Genie space, dashboard, alert or model endpoint.
- The only idle cost is storage: a few megabytes in the schema and the landing volume, until you clean up.
- Guards in the bundle: `max_concurrent_runs: 1` (runs never overlap) and `timeout_seconds: 1800` (a stuck run stops
  after 30 minutes).
- Because nothing bills while idle, a forgotten deployment costs only storage. If you still want a safety net
  (for example, a run you started and forgot), create a budget with an email alert in the Databricks account console.

## 3. Architecture

```
src/generate_synthetic_telemetry.py   (also vendored in 00_setup_and_load.py)
                                 ▼
        /Volumes/<catalog>/zeroops_demo/landing   (JSON, Auto Loader)
                                 ▼
  bronze_cell_telemetry    schema-flexible, rescued columns
                                 ▼
  silver_cell_telemetry    typed; expectation valid_latency     ← incident breaks here
                                 ▼
  gold_network_availability_kpi   hourly KPI per region          ← KPI degrades here
                                 ▼
  validate_kpi task        fails on the incident  + NOC dashboard queries
```

- **Lakeflow Declarative Pipeline** `zeroops_demo_network_ops_pipeline`: bronze, silver
  and gold, triggered (not continuous). Data-quality expectations sit on the silver layer,
  so bad rows are visible in the pipeline's data-quality tab and in its event log, which is
  published to `zeroops_demo_network_ops_event_log` in the demo schema.
- **Lakeflow Job** `zeroops_demo_network_ops_job`: load the landing files, run the pipeline
  with a full refresh, then run a KPI validation gate that fails the run when the gold table
  is empty or has NULL latency. The job has **no schedule and no trigger**: it runs only when
  you start it.
- **Unity Catalog**: everything lives in one isolated schema, `<catalog>.zeroops_demo`, so
  lineage and the RCA notebook read the real assets.
- **Serverless compute** for the pipeline, the job and the notebooks.

## 4. Deploy

### 4.1 Configure the CLI profile

Use any profile for your workspace. Do not use a profile that points at a different
workspace than the one you want to deploy to.

```bash
databricks auth login --host https://<your-workspace-host> --profile <your-profile>
export DATABRICKS_CONFIG_PROFILE=<your-profile>
databricks current-user me            # must print your user, not an error
```

`databricks.yml` contains no workspace host. The CLI takes it from your profile, so the same
bundle deploys to any workspace.

### 4.2 Choose the catalog (optional)

The bundle deploys into `<catalog>.zeroops_demo`. The default catalog is `zeroops_demo`, so
create it first (`CREATE CATALOG zeroops_demo`, or in Catalog Explorer). If you prefer another
name, point the bundle at a catalog you own:

```bash
export BUNDLE_VAR_catalog=<your-catalog>
```

The catalog must already exist. The bundle creates only the schema, the volume and the
pipeline and job.

### 4.3 Validate and deploy

```bash
./run.sh deploy
```

This runs `databricks bundle validate --strict` and then `databricks bundle deploy` for the
`zeroops_demo` target. Expected output ends with `Validation OK!` and a `Resources: ... created`
line. The deployed files land in `~/.bundle/zeroops_demo/zeroops_demo` in your workspace.

Because the target uses `mode: development`, deployed job and pipeline names carry a
`[dev <your-user>]` prefix, for example `[dev jane_doe] zeroops_demo_network_ops_job`.
This is expected.

## 5. Run it

Run the steps in this order. Each `./run.sh` command starts the job and waits for it to finish.

**Step 1, healthy baseline:**

```bash
./run.sh healthy
```

Expected: the job ends `TERMINATED SUCCESS` (about 2.5 minutes).

**Step 2, inject the controlled incident** (deterministic and reversible):

```bash
./run.sh incident
```

Expected: the job ends with result `FAILED` (life-cycle `INTERNAL_ERROR`). `setup_and_load` and `run_pipeline` succeed, and `validate_kpi`
fails with this message (the wrapper exits 0 on purpose, so read the task output):

```
VALIDATION FAILED: gold_network_availability_kpi is empty, no telemetry survived the silver data quality expectations.
```

**Step 3, walk through the RCA:** open the notebook in the deployed bundle:

```
/Workspace/Users/<you>/.bundle/zeroops_demo/zeroops_demo/files/notebooks/20_zeroops_fallback_rca
```

Set the `catalog` widget to your catalog (default `zeroops_demo`) and `schema` to `zeroops_demo`, then
run all cells while the workspace is still in the incident state (step 2). It reads real
signals (the gold KPI, the bronze schema, the pipeline event log, UC lineage and a sandbox
dry-run of the proposed fix) and narrates the documented ZeroOps steps as a simulation. The last
cell prints a JSON summary. In the incident state it looks like this (abridged):

```json
{"kpi_rows": 0, "bronze_has_latency_ms": false, "bronze_has_string_latency": true,
 "event_log_flow_progress_events_with_dq": 5, "lineage_downstream_assets": 1,
 "sandbox_rows": 720, "sandbox_non_null_latency_after_fix": 607}
```

The notebook never changes the production silver or gold tables, and it does not apply the fix.
Lineage can be empty for a few minutes after the first run (see troubleshooting).

**Step 4, recover:**

```bash
./run.sh recover
```

Expected: `TERMINATED SUCCESS` again, and the gold table is back to 120 rows.

## 6. What "working" looks like

Verified on an Azure Databricks workspace with serverless compute, CLI v1.20.0, default
settings (`mode=healthy`, `hours=24`, the generator's fixed seed).

| Check | Healthy (after step 1 or 4) | Incident (after step 2) |
|---|---|---|
| Job run | `TERMINATED SUCCESS`, about 2.5 min | Result `FAILED` at `validate_kpi`, about 2.7 min |
| `bronze_cell_telemetry` rows | 720 | 720, with a string `latency` column and no `latency_ms` |
| `silver_cell_telemetry` rows | 720 | 0 (every row fails `valid_latency`) |
| `gold_network_availability_kpi` rows | **120** (5 regions × 24 hours) | **0** |
| Average availability | 99.5% | n/a (no rows) |
| Average latency | about 31.8 ms | n/a (no rows) |
| Sites per region per hour | 6 | n/a (no rows) |
| Pipeline update | `COMPLETED` (triggered, `continuous: false`) | `COMPLETED`, all silver rows dropped by `valid_latency` |

Check the row counts in the SQL editor, replacing the catalog if you changed it:

```sql
SELECT count(*) AS gold_rows FROM `zeroops_demo`.`zeroops_demo`.gold_network_availability_kpi;
```

The RCA notebook, run in the incident state, reports `kpi_rows: 0`,
`bronze_has_latency_ms: false` and one downstream asset in lineage (the gold table). Its sandbox
dry-run recovers latency for 607 of 720 rows (84%). The 16% that stay NULL are the generator's deliberate 15% null rate on the incident feed.

The numbers come from the synthetic generator with a fixed seed, so they match on every run.

## 7. Run time and cost

| Step | Observed |
|---|---|
| Deploy (`./run.sh deploy`) | Not separately timed; a short CLI step. |
| Healthy run | 2.5 min (three runs) |
| Incident run | 2.7 min |
| RCA notebook | about 1 min (serverless notebook) |
| First run in a fresh workspace | Can be slower while serverless compute starts. |

**Cost.** The job moves about 720 rows, so the cost is the serverless job and pipeline
compute for roughly three minutes per run, plus the RCA notebook run, plus negligible storage
for the schema and volume. The demo does not use a SQL warehouse or a provisioned endpoint, and
no schedule runs in the background. To see the actual DBUs, query `system.billing.usage` filtered
by the job's `job_id` or the pipeline's `dlt_pipeline_id`. Billing rows can lag by hours.

## 8. Clean up

Check first, then remove. Neither command needs a SQL warehouse.

```bash
scripts/teardown.sh <your-profile> --dry-run    # read-only: lists what is left and what bills
scripts/teardown.sh <your-profile>              # lists, asks you to type DELETE, deletes, re-checks
```

`--dry-run` changes nothing. It exits 0 when nothing bills now or while idle, and 2 when something does.
`--yes` skips the prompt (for scripts). `--stop-only` cancels active runs and pauses schedules but deletes nothing.
`./run.sh destroy` runs the same deletion.

The deletion removes, in this order:

1. Active runs and pipeline updates of this bundle (only if they are running).
2. `databricks bundle destroy`: the job, the pipeline and the bundle files folder.
3. Anything of the job or the pipeline that `bundle destroy` left behind.
4. Every table in `<catalog>.zeroops_demo`: the bronze, silver and gold tables, the pipeline event log, and the
   RCA sandbox copy if it was left behind.
5. The landing volume and its JSON files.
6. The schema, only if it carries the demo marker comment that `00_setup_and_load` sets.

It then re-checks and reports anything still there. It keeps the catalog (you created it) and everything else in the
workspace. It never deletes a schema that another deployment of the demo still uses.

**What bills while idle:** nothing from the demo as deployed. Storage (a few megabytes) stays until the schema is
deleted. A pipeline update or a job run bills only while it runs, and `--stop-only` stops both.

`notebooks/99_cleanup.py` also drops the schema, from the UI, with the same marker check. It does not remove the job,
the pipeline or the bundle folder, so use the script for a complete cleanup.

## 9. Repository layout

```
run.sh                                 wrapper: deploy | healthy | incident | recover | destroy
scripts/teardown.sh                    dry-run check, stop, and full teardown (profile first)
databricks.yml                         bundle definition (target: zeroops_demo, no workspace host)
resources/*.yml                        pipeline and job definitions (job has no schedule)
src/generate_synthetic_telemetry.py    deterministic synthetic data generator
src/pipelines/network_ops/             bronze, silver and gold transformations
notebooks/00_setup_and_load.py         schema, volume, and landing of synthetic data
notebooks/10_validate_kpi.py           KPI validation gate (fails on the incident)
notebooks/20_zeroops_fallback_rca.py   RCA walkthrough (simulation of the documented workflow)
notebooks/99_cleanup.py                scoped cleanup (drops only the marked demo schema)
sql/kpi_dashboard_queries.sql          NOC dashboard queries (replace :catalog and :schema)
tests/test_generator.py                unit tests (deterministic output, incident shape)
docs/WALKTHROUGH_FOR_BEGINNERS.md     plain-English walkthrough, glossary and clean up
docs/                                  technical explanation and known limitations
```

Run the unit tests locally with `python3 -m pytest tests -q` (or `python3 tests/test_generator.py`).

## 10. Troubleshooting

| Symptom | Fix |
|---|---|
| `DATABRICKS_CONFIG_PROFILE: Set DATABRICKS_CONFIG_PROFILE` from `run.sh` | Run `export DATABRICKS_CONFIG_PROFILE=<your-profile>` first (step 4.1). |
| `cannot resolve bundle auth configuration: the host in the profile ... doesn't match` | A `workspace.host` was added to `databricks.yml`. Remove it and let the profile supply the host. |
| `Catalog '<name>' does not exist` or permission denied on `CREATE SCHEMA` | Use a catalog you can write to: `export BUNDLE_VAR_catalog=<your-catalog>`, or ask an admin for `CREATE SCHEMA` and `CREATE VOLUME` on the catalog. |
| `./run.sh incident` exits non-zero | Expected. The `validate_kpi` gate fails by design. Read the task output for `VALIDATION FAILED`. |
| The job run shows `FAILED` after `./run.sh healthy` | Open the run URL the CLI prints. Check that serverless jobs and pipelines are enabled, and that the catalog exists. Then run `./run.sh healthy` again. |
| The CLI output stops streaming during a run | Serverless compute can take a while to start. Follow the run URL the CLI prints, or run the command again. |
| `bundle run` cannot find the job | The job name carries the `[dev <user>]` prefix. Search Workflows for `zeroops_demo_network_ops_job`. |
| The pipeline cannot find data | Run `setup_and_load` first, which `./run.sh healthy` and `./run.sh incident` do for you. Check that the volume `<catalog>.zeroops_demo.landing` has JSON files. |
| `event_log` is not queryable in the RCA notebook | The notebook falls back to the pipeline's Data quality tab. The event log only exists after the pipeline has run at least once. |
| The lineage system table is empty | Lineage can lag by a few minutes after the first run. Re-run the RCA notebook later, or use the Lineage tab in Catalog Explorer. |
| `Refusing to drop ...: it does not carry the demo marker comment` | The schema was not created by this demo, so the cleanup notebook leaves it alone. Drop it yourself if you are sure it is yours. |
| The queries in `sql/kpi_dashboard_queries.sql` fail | Replace `:catalog` and `:schema` with your catalog and `zeroops_demo` before running them. |
| `bundle destroy` reports a missing resource | The pipeline or job was already removed. `scripts/teardown.sh` treats this as success. Run `scripts/teardown.sh <profile> --dry-run` to confirm nothing is left. |
| `scripts/teardown.sh` refuses: `DATABRICKS_HOST or DATABRICKS_TOKEN is set` | Those variables can override the profile and point the script at another workspace. Unset them and run again. |

## 11. More detail

- [`docs/technical_explanation.md`](docs/technical_explanation.md): the product workflow, the
  demo's architecture, and what is and is not verified.
- [`docs/known_limitations.md`](docs/known_limitations.md): product availability limits and the
  claims this demo deliberately avoids.

Product claims are cited in the docs. The primary source is the Databricks blog post
[Introducing Genie ZeroOps](https://www.databricks.com/blog/introducing-genie-zeroops).

## License

Apache License 2.0. See [LICENSE](LICENSE). Copyright 2026 Pedro Algaba.
