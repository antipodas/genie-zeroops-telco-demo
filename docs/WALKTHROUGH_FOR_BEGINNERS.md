# Genie ZeroOps demo: walkthrough for beginners

This guide is for someone who has never used Databricks and has never worked in a network operations center.
It explains what the demo shows, why it matters, what you will see on each screen, and how to clean up.
The technical details are in the [README](../README.md).

Everything in the demo is synthetic (made-up). Viewo Telecom is a fictional operator.

---

## 1. What the demo is about

Picture a mobile phone network. It is made of thousands of **cell sites**: masts with radio equipment that connect
phones. Every cell site sends a short status report every hour. The report says how fast data got through (latency),
how much traffic it carried, how many people were connected, and how many data packets were lost.

A data team collects these reports and turns them into one health number per region, every hour: **network
availability**. The **NOC** (network operations center) is the team that watches the network around the clock. It
looks at this number on a dashboard. If the number drops, the NOC investigates.

The demo shows what happens when the reports change format without warning:

1. A supplier changes the latency field from a number to text. Data still arrives, but the health number goes blank.
2. The pipeline keeps running, so it does not fail by itself. The demo adds a final check, the **KPI gate**, which
   fails the job when the health number is blank.
3. A root-cause walkthrough finds the change, shows which tables and dashboards depend on it, and proposes a fix.
4. The fix is tried on a copy of the data. A person decides whether it goes to production.
5. The demo returns to a healthy state.

## 2. Why this matters for a business

- A blank or wrong health number can hide a real outage, or send engineers after a problem that does not exist.
- Finding the fix is often quick. Finding out what broke, what depends on it, and who is affected can take hours
  when it is done by hand.
- The demo shows the steps that the Genie ZeroOps product is meant to automate: noticing the failure, tracing it,
  measuring the impact, proposing a fix, and waiting for a person to approve it.

**Be clear about what is simulated.** Genie ZeroOps is a Databricks product in private preview, which means limited
access arranged through a Databricks account team. This demo does not call it. Notebook `20_zeroops_fallback_rca`
is a simulation. It reads real signals from the workspace (the job status, the pipeline log, the table structure,
the lineage, the health table) and narrates the steps the product is documented to take. Its output is not produced
by Genie ZeroOps.

## 3. Glossary

Only the terms used in this guide.

- **Databricks**: a cloud platform for storing data, processing it, and analysing it in one place.
- **Workspace**: your own Databricks site, opened in a web browser.
- **Notebook**: a document made of code cells that you can run one by one, with explanatory text between them.
- **Deploy**: install the demo in your workspace.
- **Job**: a saved list of steps that run in order. Here the steps are: load the data, run the pipeline, check the result.
- **Job run**: one execution of a job.
- **Pipeline**: a set of data transformations that Databricks runs for you. Here it turns the raw reports into the health numbers.
- **Serverless**: Databricks supplies and manages the computers that run jobs and pipelines. You pay only while they run.
- **Unity Catalog**: the Databricks layer that keeps track of data and of who may see it.
- **Catalog, schema, table**: three levels of naming. A catalog holds schemas, a schema holds tables, and a table holds the data.
- **Volume**: a folder in Unity Catalog that holds files. Here it holds the raw JSON reports.
- **Telemetry**: automatic status reports sent by equipment. The word appears in some table names.
- **Bronze, silver, gold**: the three stages of the pipeline. Bronze holds the data as it arrived. Silver holds cleaned, typed data. Gold holds the summary that the NOC reads.
- **Data quality expectation**: a rule inside the pipeline, for example "latency must be a number". Rows that break the rule are dropped and counted.
- **Event log**: the pipeline's own record of each run, including how many rows passed or failed each rule.
- **KPI**: key performance indicator, a number that shows how well something works. Here it is availability, latency and packet loss per region per hour.
- **KPI gate**: the final check in the job. It fails the run when the health number is empty or blank, so a bad number cannot pass unnoticed.
- **Lineage**: a map of where a table's data comes from and which tables and dashboards depend on it.
- **Root cause analysis (RCA)**: working out why something broke.
- **Cell site**: a mast with radio equipment that connects phones.
- **NOC**: network operations center, the team that watches the network.
- **Genie**: Databricks's assistant for asking questions about data in plain English. This demo does not create a Genie space.
- **Genie ZeroOps**: a Databricks AI agent, in private preview, that watches production data, investigates failures and proposes fixes for a person to approve. The demo only simulates it.
- **Bundle**: the folder of configuration files that describes everything the demo deploys. A command-line tool deploys it and removes it.
- **CLI**: the Databricks command-line tool, called `databricks`.
- **Profile**: a saved login in the CLI settings, for one workspace.
- **Dry run**: a check that only reads and changes nothing.
- **Budget alert**: an email from the Databricks account console when spending passes a limit you set.
- **Latency**: the delay, in milliseconds, before data gets through. Lower is better.
- **Availability**: the share of time a service is up, in percent. Higher is better.
- **Packet loss**: the share of data packets that never arrived, in percent. Lower is better.

## 4. Before you start

- Read the permissions and cost section in the [README](../README.md#before-you-deploy-permissions-and-cost).
- Install the Databricks CLI, log in with a profile, and choose a catalog (README sections 4.1 and 4.2).
- Charges start only when the serverless compute runs the jobs and pipelines, not when you read or deploy.

## 5. Step by step after you deploy

### Step 1: deploy

From the repository folder, run `./run.sh deploy`. Look for the words `Validation OK!` and a line saying resources were
created. That line means the job and the pipeline now exist in your workspace. Nothing has run yet.

### Step 2: find the job

Open your workspace in the browser and go to the list of jobs and pipelines (the sidebar entry may be called
Workflows). Search for `zeroops_demo_network_ops_job`. Your name appears in square brackets in front of it, as
`[dev your_name]`, because the demo deploys in development mode. Open the job.

You see three steps in a row: `setup_and_load`, `run_pipeline` and `validate_kpi`. Each step shows its own status,
success or failure.

### Step 3: the healthy run

Run `./run.sh healthy` in the terminal and wait about two and a half minutes. The job ends with a success status.

What happened:

- `setup_and_load` created the schema and the landing volume, then wrote 720 synthetic status reports. That is 5 regions, 6 cell sites each, for 24 hours.
- `run_pipeline` turned the reports into the bronze, silver and gold tables.
- `validate_kpi` read the gold table and found the health numbers complete. It passed.

### Step 4: read the health numbers

In the browser, open **Catalog Explorer** (the part of Unity Catalog that lists your data), then your catalog, then `zeroops_demo`, then the table
`gold_network_availability_kpi`. Open its preview. You should see **120 rows**: 5 regions multiplied by 24 hours.
Each row is one region in one hour.

The columns:

- `event_hour` and `region`: when and where the row applies.
- `avg_availability_pct`: about **99.5** in the healthy run. The share of time the region's cell sites were up.
- `avg_latency_ms`: about **31.8** in the healthy run. The average delay in milliseconds. Lower is better.
- `avg_packet_loss_pct`: the packet loss, the share of data packets that never arrived.
- `total_active_users`: the number of people connected across the region's cell sites in that hour.
- `sites_reporting`: the number of cell sites that sent a report. The demo has 6 per region, so 6 means nothing is missing.

### Step 5: break it on purpose

Run `./run.sh incident`. This loads reports in which the latency field has been renamed and changed to text, and some
values are blank. The wrapper script prints that the job failed as expected, because that is the point.

Open the job again. It shows a failure at `validate_kpi`, with this message:

```
VALIDATION FAILED: gold_network_availability_kpi is empty, no telemetry survived the silver data quality expectations.
```

What it means: the KPI gate stopped the run. Without that gate, the run would look successful, and the NOC would
see an empty or blank health number.

### Step 6: see the pipeline's view

Open the pipeline `zeroops_demo_network_ops_pipeline`, from the job's run page or from the list of jobs and pipelines.
The graph shows bronze, silver and gold. Open the data quality view. You should see the rule `valid_latency` dropping rows.

In the bronze table, the latency column is now text named `latency`, and the number-typed `latency_ms` has gone.
Silver and gold have no rows. The event log, the pipeline's own record of each run, shows the same rows being dropped.

What it means: the supplier changed the field's name and type. The rule `valid_latency` says "latency must be a number",
so every row breaks it and is dropped.

### Step 7: walk through the root cause analysis (RCA) notebook

Open the notebook `20_zeroops_fallback_rca` in the bundle folder. The path is in the README (section 5, step 3).
Set `catalog` to your catalog and `schema` to `zeroops_demo`. Run all cells while the workspace is still in the
incident state, that is, before you run the recovery.

Read the stages it prints. The notebook says at the start that it is a simulation.

- **Detect**: the health table is empty (0 rows, against 120 when healthy).
- **Root cause**: the bronze table has `latency` as text and no `latency_ms`.
- **Impact**: the lineage lists the tables that depend on the broken one. The README documents the chain as silver, then gold, then the NOC dashboard. Lineage can take a few minutes to appear after the first run.
- **Remediation**: a small code change that accepts both the old and the new format.
- **Validate**: the fix is tried on a copy of the bronze data, never on production. The expected result is 607 of 720 rows recovering a latency value, about 84 percent. The rest stay blank because the demo's generator blanks 15 percent of the new-format values on purpose.
- **Human approval**: the notebook stops here. Nothing in production has changed.

The last cell prints a JSON summary with the counts.

### Step 8: recover

Run `./run.sh recover`. The job runs in healthy mode again and ends with a success status. The gold table is back to
120 rows.

## 6. The short version

1. `./run.sh deploy`
2. `./run.sh healthy`: expect success and 120 gold rows.
3. `./run.sh incident`: expect a failure at `validate_kpi`.
4. Run the root-cause notebook while the incident is active.
5. `./run.sh recover`: expect success again.

## 7. What is real and what is simulated

- **Real**: the pipeline, the job, the tables, the data quality rule, the KPI gate, the lineage, the event log, the failure you see, and the numbers.
- **Simulated**: the stages of the root-cause notebook, presented as the documented Genie ZeroOps workflow. The demo does not create a Genie space and does not call Genie ZeroOps.
- **Synthetic**: all data, region names and cell-site names are made up.

## 8. Clean up

Run a dry run first. It only reads and changes nothing:

```bash
scripts/teardown.sh <your-profile> --dry-run
```

It lists what is still in the workspace and whether anything bills while idle. After a normal run, nothing bills.

Then remove everything the demo created:

```bash
scripts/teardown.sh <your-profile>
```

Type `DELETE` when it asks. The script removes the job, the pipeline, the tables, the landing volume, the schema and
the bundle folder, then checks again. It keeps the catalog, because you created it.

If you deployed and walked away, the demo costs only a few megabytes of storage, because nothing bills while idle.
If you want a safety net anyway, create a budget with an email alert in the Databricks account console.
