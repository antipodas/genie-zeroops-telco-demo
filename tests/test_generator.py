"""Unit tests for the synthetic telemetry generator (deterministic + incident shape).

Run: python3 -m pytest tests/ -q   (or) python3 tests/test_generator.py
"""
import sys
import os
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from generate_synthetic_telemetry import generate, REGIONS, SITES_PER_REGION  # noqa: E402

START = datetime(2026, 9, 15, tzinfo=timezone.utc)
EXPECTED_PER_HOUR = len(REGIONS) * SITES_PER_REGION  # 5 * 6 = 30


def test_row_count():
    rows = generate("healthy", hours=3, seed=1, start=START)
    assert len(rows) == 3 * EXPECTED_PER_HOUR


def test_deterministic():
    a = generate("healthy", hours=2, seed=7, start=START)
    b = generate("healthy", hours=2, seed=7, start=START)
    assert a == b, "same seed must produce identical output"


def test_healthy_has_numeric_latency():
    rows = generate("healthy", hours=1, seed=1, start=START)
    assert all("latency_ms" in r and isinstance(r["latency_ms"], (int, float)) for r in rows)
    assert all("latency" not in r for r in rows)


def test_incident_renames_and_nulls_latency():
    rows = generate("incident", hours=5, seed=1, start=START)
    # latency_ms removed; latency present (string or None)
    assert all("latency_ms" not in r for r in rows)
    assert all("latency" in r for r in rows)
    types = {type(r["latency"]).__name__ for r in rows}
    assert "str" in types  # some string values
    assert any(r["latency"] is None for r in rows), "incident must include some NULLs"


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")
    print("All generator tests passed.")
