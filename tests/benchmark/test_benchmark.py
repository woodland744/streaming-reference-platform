"""The query experiment's guards (U18; R38, KTD73), on small datasets: it refuses to report when
the dataset hash differs from the recorded one, and an end-to-end run over 2,000 events gives
identical results before and after the change, with plans, sizes and timing distributions, and
drops only the database it created."""

import sys
from pathlib import Path

import psycopg
import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import benchmark_query  # noqa: E402

CONFIG = {**benchmark_query.json.loads(benchmark_query.CONFIG.read_bytes()), "cold_runs": 2, "warm_runs": 3}


def bench_databases():
    with psycopg.connect(dbname="postgres", autocommit=True) as conn:
        return [d for (d,) in conn.execute("SELECT datname FROM pg_database WHERE datname LIKE 'srp_bench_%'")]


def test_it_refuses_a_dataset_whose_hash_differs_from_the_recorded_one(tmp_path):
    before = bench_databases()
    with pytest.raises(SystemExit, match="refusing to report"):
        benchmark_query.run(tmp_path, CONFIG, events=200, expect_hash="0" * 64)
    assert bench_databases() == before and not (tmp_path / "benchmark.json").exists()


def test_a_small_run_reports_identical_results_before_and_after_the_change(tmp_path):
    digest = benchmark_query.dataset(CONFIG["seed"], 2000)[3]
    before = bench_databases()
    report = benchmark_query.run(tmp_path, CONFIG, events=2000, expect_hash=digest)
    assert report["identical_results"] == {"booking_by_region": True, "fee_trend": True}
    assert report["dataset"]["outcomes"] == {"applied": 2000}
    for phase in ("before", "after"):
        for q in report["phases"][phase]["queries"].values():
            assert [q["stats_ms"][k]["n"] for k in ("cold", "warm")] == [2, 3]
            assert q["plan"][0]["Plan"] and "Shared Hit Blocks" in q["plan"][0]["Plan"]
    sizes = [report["phases"][p]["sizes"]["fct_booking"]["index_bytes"] for p in ("before", "after")]
    assert sizes[1] > sizes[0]                                  # the change added an index
    assert bench_databases() == before and (tmp_path / "benchmark.json").exists()


@pytest.mark.parametrize("values", [
    [175.6, 328.5, 150.0, 160.0, 170.0],          # five cold runs: the exclusive method put p90 past max
    [1.0, 2.0], [5.0], [float(i) for i in range(20)], [3.0, 3.0, 3.0]])
def test_the_timing_summary_stays_ordered(values):
    sys.path.insert(0, str(REPO / "scripts"))
    import render_benchmark

    s = render_benchmark.summarize(values)
    assert s["min"] <= s["median"] <= s["p90"] <= s["max"] and s["n"] == len(values), s
