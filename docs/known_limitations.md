# Known Limitations

_Read alongside the README._

## Product / availability limitations
1. **Genie ZeroOps is Private Preview**, not GA. Behavior, UI, APIs, and scope may change.
2. **Not necessarily enabled in your workspace.** ZeroOps is not listed in every region's
   feature support table, and entitlement is granted through the account team. The live product
   workflow is therefore **not** exercised by this demo.
3. **No published enrollment UI/API.** Enrollment is via the Databricks account team into
   Private Preview. This demo does not (and must not) invoke an undocumented enrollment path.
4. **UI paths for the incident inbox / RCA / approval are not in published docs.** The
   transcript describes them as documented product behavior, marked DOCUMENTATION-ONLY.
5. **GCP availability unconfirmed.** Only AWS is explicitly confirmed; Azure is stated as
   part of the Genie family but region-level availability is undocumented.

## Demo scope limitations (the fallback)
6. The RCA/impact/remediation/validation steps in `20_zeroops_fallback_rca.py` are a
   **simulation** built on real signals: they narrate what ZeroOps *would* do per the docs.
   They are **not** live ZeroOps output. No fabricated ZeroOps incident, PR, or verdict is presented.
7. The "sandbox validation" step validates the fix on **real production data in an isolated
   sandbox table**, created and driven by this demo (not the ZeroOps agent). The documented
   product mechanism is a **zero-copy shallow clone**; this demo uses a materialized copy
   (CTAS) instead because the monitored assets are **streaming tables** and Delta `SHALLOW
   CLONE` is not supported on streaming tables. The validation result is real; the clone
   mechanism is approximated (verified: the shallow-clone attempt returns
   `STREAMING_TABLE_OPERATION_NOT_ALLOWED`).
8. Data is **100% synthetic**. Region labels, site IDs, and metrics are fictional and do not
   represent real Viewo Telecom network topology, performance, or subscribers.
9. Serverless SQL warehouse and pipeline compute must be available in the workspace; cold
   starts add a few minutes to first runs.

## Claims deliberately avoided
Per the accuracy rules, this demo does **not** claim ZeroOps is "always" correct, "fully
autonomous", provides a "zero-copy sandbox" *in this workspace*, has "no production access",
is "available on all clouds", or is "GA": none of these are verified for this environment.
Where the product docs use a phrase (e.g. zero-copy clones), it is attributed to the docs,
not asserted as observed here.
