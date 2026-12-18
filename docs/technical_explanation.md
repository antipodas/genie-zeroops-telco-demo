# Genie ZeroOps: Full Technical Explanation

_Audience: technical (data platform, SRE and data engineering)._
_Primary source: [Introducing Genie ZeroOps](https://www.databricks.com/blog/introducing-genie-zeroops).
Every claim is tagged ✅ VERIFIED (official docs/blog), 🟡 INTERNAL, or 🔧 DEMO
(implemented by this demo, not the product)._

---

## 1. What Genie ZeroOps is and the problem it solves

✅ Genie ZeroOps is a **platform-native, background AI agent** that operates data and AI
workloads **after** deployment. It continuously monitors production assets, **detects**
problems (including silent ones), **investigates root cause**, **proposes and validates a
fix**, and surfaces it to a human for **approval before any production change**. The problem
it targets is operational toil: the long, manual gap between an alert firing and an engineer
understanding *what broke, what it affects, and how to fix it safely*.

✅ It is complementary to **Genie Code** (which helps developers *build and debug* assets):
Code builds them, ZeroOps *keeps them healthy in production*.
Source: [Agentic Data Engineering with Genie Code and Lakeflow](https://www.databricks.com/blog/agentic-data-engineering-genie-code-and-lakeflow).

## 2. Supported asset types (in the discovered product version)

✅ Private Preview supports **Lakeflow Jobs, Lakeflow Declarative Pipelines, tables
(with data-quality monitoring), and ML workloads**. Apps and Lakebase are on the roadmap,
not in the current preview. This demo uses **a pipeline, a job, and tables**: all supported
types: which is why it is "ZeroOps-ready".

## 3. The workflow: detect → RCA → impact → remediate → validate → approve

- ✅ **Detect / prioritize.** Continuous monitoring of platform observability (metrics,
  logs, run history) and **Data Quality Monitoring** signals (freshness, completeness,
  null-rate, row-count, schema drift). Detects **silent failures**, not just hard task
  failures. Incidents are prioritized (inbox ordered by severity).
- ✅ **RCA.** Uses **Unity Catalog metadata and lineage** to trace a failure to its upstream
  cause and classify it (code bug, upstream schema change, or data-quality issue).
- ✅ **Impact analysis.** Uses lineage to compute the **blast radius**: every downstream
  asset (tables, jobs, models, dashboards) affected.
- ✅ **Remediation.** Agentic code generation drafts a fix, drawing on workload context
  (Git history, tickets). The fix lands as a **pull request**.
- ✅ **Validate safely.** The fix is exercised in a **secure sandbox on zero-copy (shallow)
  clones** of production tables, with scoped permissions and network isolation: real
  production data is referenced, not copied, and production is not at risk.
- ✅ **Approve (human gate).** Results (summary, RCA, impact viz, proposed fix, validation
  outcome) appear in an **inbox**; a human reviews, iterates, and approves. **Remediation is
  not automatic**: human review is the final gate before production.

### How this demo maps to each stage (🔧 DEMO, real signals)
| Stage | Real signal in this demo |
|-------|--------------------------|
| Detect | `validate_kpi` task **fails**; gold KPI is **empty** (0 rows vs. 120 healthy) |
| RCA | Bronze schema shows `latency_ms` gone, string `latency` present; silver DQ expectation `valid_latency` drops 100% of rows (Lakeflow event log / pipeline "Data quality" tab) |
| Impact | UC lineage: `silver_cell_telemetry → gold_network_availability_kpi → NOC dashboard` |
| Remediate | Concrete `coalesce(latency_ms, regexp cast of latency)` fix in silver |
| Validate | Isolated sandbox **copy** of real bronze data; apply fix; confirm latency recovers (shallow clone unsupported on streaming tables) |
| Approve | Notebook stops at the boundary; recovery is a human-triggered re-run/merge |

## 4. How platform metadata is used

✅ **Unity Catalog** provides governance, permissions, metadata and **lineage** (the basis
for RCA and impact). ✅ **Lakeflow** pipelines/jobs are the monitored assets and emit run
history and **data-quality expectation** metrics (the Lakeflow **event log**). ✅ **Data
Quality Monitoring** learns each table's historical behavior and flags staleness/missing
rows/anomalies without manual thresholds, feeding ZeroOps detection. ✅ **Data
Classification** signals (e.g. PII) also inform detection.

## 5. What the agent can and cannot access

- ✅ Operates **under Unity Catalog governance**: it can only access data the configured
  identity is entitled to; it **cannot bypass UC ACLs or escalate privileges**.
- 🟡 Runs as a configured **user or service principal**; actions are attributable for audit.
- ✅ During validation it works on **clones inside an isolated sandbox** with network
  isolation: it cannot reach outside systems or mutate production during validation.

## 6. Sandboxing / clones / dry runs / PRs / automatic remediation

- ✅ **Zero-copy (shallow) clones** + scoped sandbox + network isolation for validation.
- ✅ **Dry-run** validation loop before anything is proposed for production.
- ✅ Fixes are delivered as **pull requests**; approval integrates with existing PR/CI flows.
- ✅ **No automatic production remediation**: a human approves. *(This demo deliberately
  never claims "fully autonomous" or "no production access"; see `known_limitations.md`.)*
- 🔧 This demo demonstrates safe validation on real production data in an **isolated sandbox
  table**, created by the demo notebook (not the ZeroOps agent). Note: the documented product
  mechanism is a **zero-copy shallow clone**, but the demo's monitored assets are **streaming
  tables** (pipeline outputs), and Delta `SHALLOW CLONE` is **not supported on streaming
  tables** (`STREAMING_TABLE_OPERATION_NOT_ALLOWED`): so the demo uses a materialized copy
  (CTAS) instead. The validation *result* is real; the clone *mechanism* is approximated.

## 7. Why the demo's root cause is technically credible

The silver transformation is intentionally coupled to a **numeric `latency_ms`**. The
upstream provider (synthetic) renames it to a **string `latency`** with ~15% nulls. In
Auto Loader rescue mode, bronze captures the new shape; silver's `@dlt.expect_or_drop
("valid_latency", "latency_ms IS NOT NULL …")` then drops **100% of rows** because
`latency_ms` resolves to NULL for every incident row. Silver is therefore empty, the gold
KPI is empty, and the validation gate fails with:
`VALIDATION FAILED: gold_network_availability_kpi is empty: no telemetry survived the silver
data-quality expectations.` _(Observed during testing.)_ This is exactly the "upstream
schema change" class ZeroOps is documented to detect and classify: diagnosable from the
bronze schema + the DQ expectation metrics + UC lineage. (In a partial-regression variant , 
only some feeds change: the KPI would instead show NULL `avg_latency_ms` and reduced
`sites_reporting` for affected hours; the demo uses the full 100%-drop form for clarity.)

## 8. Security, privacy, residency, networking, identity, audit

- ✅ **Permissions/identity:** UC-governed; runs as user/SP; no privilege escalation.
- ✅ **Privacy:** validation uses clones referencing production data inside an isolated
  sandbox: data does not leave production.
- 🟡/⚠️ **Data residency:** follows the Azure Databricks Designated Services / Geographies
  model in general ([Azure geos](https://learn.microsoft.com/en-us/azure/databricks/resources/databricks-geos));
  ZeroOps-specific residency is **not separately documented** (⚠️ UNVERIFIED).
- ⚠️ **Audit:** ZeroOps actions are expected to be attributable/auditable, but the specific
  audit-log/system-table schema is **not documented** in preview material.
- 🟡 **Prompt injection:** the agent's inputs need the same care as any other untrusted text; the approval gate is the control that matters here.

## 9. Preview / availability / regional / tier gating

- ✅ **Private Preview**; ✅ AWS confirmed; 🟡 Azure as part of the Genie family; ⚠️ Azure
  region availability for every region **not** confirmed in the feature-region table;
  ⚠️ GCP unconfirmed. Enrollment is **account-team-gated**; no public enrollment API/UI.

## 10. Product vs. this demo

- **Product provides:** the detection/RCA/impact/remediation/validation/approval agent,
  the incident inbox, the sandbox with zero-copy clones, and the PR/approval integration.
- **This demo provides:** the synthetic scenario, the real pipeline/job/tables/lineage/DQ
  signals, the deterministic reversible incident, and a **narrated simulation** of the
  ZeroOps workflow over those real signals (the fallback), plus a real shallow-clone dry-run.

## 11. Relationships (only where documented)

- ✅ **Genie Code** builds/debugs; **ZeroOps** operates in production (complementary).
- ✅ **Lakeflow** jobs/pipelines are the monitored assets; Lakeflow DQ feeds detection.
- ✅ **Unity Catalog** is the governance + lineage foundation.
- ✅ **Data Quality Monitoring** detects anomalies; **ZeroOps** diagnoses + proposes fixes
  (not the same product).
- ✅ Approval **integrates with external tools** (GitHub PRs, Jira). ⚠️ Slack notifications
  "considered", not confirmed for preview.

## 12. A realistic Viewo Telecom adoption path

1. **Pilot:** enroll 1-2 non-critical Lakeflow pipelines + their gold tables into ZeroOps
   (via account-team PrPr enrollment) in a single region/workspace.
2. **Asset enrollment:** expand to a domain (e.g. network-ops KPIs), opting assets in/out.
3. **Ownership:** define who owns the ZeroOps inbox per domain (NOC data-eng team) and who
   approves fixes; wire approvals into the existing GitHub/Jira flow.
4. **Approval workflow:** keep human approval mandatory initially; measure fix quality.
5. **Measurements:** track MTTR before/after, % incidents auto-diagnosed, fix acceptance
   rate, false-positive rate, engineer hours saved.
6. **Rollout risks:** preview maturity (behavior may change), Azure region availability to
   confirm with the account team, governance sign-off on sandbox/clone data handling,
   change-management integration, and clear ownership to avoid alert fatigue.
