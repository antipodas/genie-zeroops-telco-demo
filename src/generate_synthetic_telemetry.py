"""
Synthetic cell-site network telemetry generator for the Genie ZeroOps demo.

100% SYNTHETIC. No real Viewo Telecom subscriber, network, employee or production data.
Deterministic (seeded) so the demo is repeatable. Produces an hourly stream of
cell-site telemetry rows for a fictional radio-access network.

Two modes:
  --mode healthy   : well-formed telemetry (the "before" / recovered state)
  --mode incident  : injects the controlled data-quality regression:
                     the upstream provider renames `latency_ms` -> `latency`
                     and emits it as a STRING with occasional nulls. This is the
                     reversible, deterministic failure the demo investigates.

Output: newline-delimited JSON to stdout, or a file via --out. On Databricks the
companion notebook writes the rows to the bronze Delta table instead.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
from datetime import datetime, timedelta, timezone

# Fictional Viewo Telecom-style network regions (synthetic labels only).
REGIONS = [
    "ES-MAD-CENTRO",
    "ES-BCN-NORTE",
    "ES-SEV-SUR",
    "ES-VAL-ESTE",
    "ES-BIL-NORTE",
]

# A handful of synthetic cell sites per region.
SITES_PER_REGION = 6

# Nominal (healthy) operating ranges.
NOMINAL_LATENCY_MS = (18, 45)          # good radio latency
NOMINAL_PACKET_LOSS = (0.0, 0.8)       # percent
NOMINAL_THROUGHPUT_MBPS = (80, 950)
NOMINAL_ACTIVE_USERS = (50, 4000)
AVAILABILITY_HEALTHY = (99.0, 100.0)   # percent


def _sites():
    for region in REGIONS:
        for i in range(1, SITES_PER_REGION + 1):
            yield region, f"{region}-CELL-{i:03d}"


def _base_record(rng: random.Random, ts: datetime, region: str, site: str) -> dict:
    return {
        "event_ts": ts.isoformat(),
        "region": region,
        "site_id": site,
        "latency_ms": round(rng.uniform(*NOMINAL_LATENCY_MS), 1),
        "packet_loss_pct": round(rng.uniform(*NOMINAL_PACKET_LOSS), 3),
        "throughput_mbps": round(rng.uniform(*NOMINAL_THROUGHPUT_MBPS), 1),
        "active_users": rng.randint(*NOMINAL_ACTIVE_USERS),
        "availability_pct": round(rng.uniform(*AVAILABILITY_HEALTHY), 3),
        "signal_quality_db": round(rng.uniform(-95, -60), 1),
    }


def _apply_incident(record: dict, rng: random.Random) -> dict:
    """Controlled, deterministic regression.

    Upstream provider ships a schema/type change: `latency_ms` (double) is renamed
    to `latency` and emitted as a STRING, with ~15% nulls. The downstream silver
    transformation expects a numeric `latency_ms`, so the KPI that averages latency
    and derives availability silently degrades (NULLs) before the job task fails on
    the strict cast. Fully reversible: switch back to --mode healthy.
    """
    value = record.pop("latency_ms")
    if rng.random() < 0.15:
        record["latency"] = None
    else:
        # String, sometimes with a stray unit suffix, realistic bad upstream data.
        record["latency"] = f"{value}" if rng.random() < 0.7 else f"{value}ms"
    return record


def generate(mode: str, hours: int, seed: int, start: datetime):
    rng = random.Random(seed)
    rows = []
    for h in range(hours):
        ts = start + timedelta(hours=h)
        for region, site in _sites():
            rec = _base_record(rng, ts, region, site)
            if mode == "incident":
                rec = _apply_incident(rec, rng)
            rows.append(rec)
    return rows


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=["healthy", "incident"], default="healthy")
    p.add_argument("--hours", type=int, default=24, help="hours of telemetry to emit")
    p.add_argument("--seed", type=int, default=42, help="RNG seed (deterministic)")
    p.add_argument(
        "--start",
        default=None,
        help="ISO start timestamp (UTC). Default: 24h before a fixed demo epoch.",
    )
    p.add_argument("--out", default=None, help="output file (default: stdout)")
    args = p.parse_args(argv)

    # Fixed demo epoch keeps runs reproducible regardless of wall clock.
    if args.start:
        start = datetime.fromisoformat(args.start)
    else:
        start = datetime(2026, 9, 15, 0, 0, tzinfo=timezone.utc) - timedelta(hours=args.hours)

    rows = generate(args.mode, args.hours, args.seed, start)

    sink = open(args.out, "w") if args.out else sys.stdout
    try:
        for r in rows:
            sink.write(json.dumps(r) + "\n")
    finally:
        if args.out:
            sink.close()
    if args.out:
        print(f"Wrote {len(rows)} rows ({args.mode} mode) to {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
