"""Offline Mac acceptance from a clean reviewed checkout with frozen inputs.

From the repository root in the project Python 3.11 environment, with the
accepted Macro package in the current directory and both runs already expanded:

    export PYTHONPATH=.
    python -m scripts.accept_visualization_august
    python scripts/smoke_tests/100_109/108_macro_regime_static_deployment.py --run artifacts/regime/runs/macro_regime_production_202608_corrected_ec64d03c751e1117 --reporting-month 2026-08

The smoke uses temporary
outputs. Override --archive, --macro or --local for other storage locations.
No acquisition, scoring, extraction or publication. Require both commands to
exit zero. A missing accepted input is a blocked check, never a fixture pass.
"""

import argparse
import hashlib
from pathlib import Path
import tarfile
from time import perf_counter

import pandas as pd
from scripts.build_macro_regime_site import DC_GEO_ID
from scripts.validate_governed_local_acs5 import LP1_MANIFEST
from regime.serving_input import sha256_file
from visualization.macro import MacroAdapter, REGISTRIES
from visualization.local import LocalAdapter
from visualization.regime_snapshot import resolve_snapshot

RUN = "macro_regime_production_202608_corrected_ec64d03c751e1117"
PACKAGE = "af425638c3d182a52e42bdc4764383ecb9f5d37c39c620542303b8d76491f2aa"
MONTH = "2026-08"


def inventory(args):
    return {
        path: sha256_file(path)
        for root in (args.macro, args.local)
        for path in root.rglob("*")
        if path.is_file()
    } | {args.archive: sha256_file(args.archive)}


def check_macro(args, before):
    assert before[args.archive] == PACKAGE and args.macro.name == RUN
    with tarfile.open(args.archive) as archive:
        matches = [m for m in archive if m.isfile() and Path(m.name) == Path(RUN) / "manifest.json"]
        assert len(matches) == 1
        pin = hashlib.sha256(archive.extractfile(matches[0]).read()).hexdigest()
    adapter = MacroAdapter(args.macro, MONTH, expected_manifest=pin)
    market = adapter.market(DC_GEO_ID, "Washington DC")
    original = resolve_snapshot(args.macro, DC_GEO_ID, *REGISTRIES, reporting_month=MONTH)
    assert market.current == original.current
    current = market.current
    assert (current["major_regime"], current["minor_regime"]) == ("recovery", "early_recovery")
    assert (current["demand_score"], current["supply_score"]) == (-0.14428274526538307, -0.25562828456474124)
    snapshot = adapter.snapshot(DC_GEO_ID)
    for left, right in (
        (snapshot.drivers, original.drivers),
        (snapshot.metric_drivers, original.metric_drivers),
    ):
        assert left.keys() == right.keys()
        for key in left:
            pd.testing.assert_frame_equal(left[key], right[key], check_exact=True)
    print("Macro DC August scores, regime and driver parity passed")


def check_local(path):
    start = perf_counter()
    adapter = LocalAdapter(path, MONTH, expected_manifest=LP1_MANIFEST)
    loaded = perf_counter()
    end = adapter.context.cutoff
    assert len(adapter.catalog) == 139
    classified = 0
    frames = {
        key: []
        for key in (
            "regime_assignments",
            "metric_contributions",
            "dimension_contributions",
            "feature_contributions",
        )
    }
    for geo in adapter.catalog.index:
        market = adapter.market(geo)
        frames["regime_assignments"].append(market.trajectory.drop(columns="gap_before"))
        for key in ("metric_contributions", "dimension_contributions", "feature_contributions"):
            frames[key].append(market.evidence[key])
        for current, key, date in (
            (market.metrics, "metric_contributions", "evaluation_date"),
            (market.dimensions, "dimension_contributions", "date"),
        ):
            expected = market.evidence[key]
            pd.testing.assert_frame_equal(current, expected[expected[date].eq(end)], check_exact=True)
        rows = market.trajectory[market.trajectory.date.eq(end)]
        if rows.empty:
            assert market.current is None
        else:
            classified += 1
            row = rows.iloc[0]
            assert market.current["as_of_date"] == end
            for key, column in (
                ("demand_score", "demand_strength_score"),
                ("supply_score", "supply_pressure_score"),
                ("regime_strength", "regime_strength"),
                ("major_regime", "major_regime"),
                ("minor_regime", "minor_regime"),
            ):
                assert market.current[key] == row[column]
    resolved = perf_counter()
    assert classified == 109 and len(adapter.catalog) - classified == 30
    for key, parts in frames.items():
        source = pd.read_parquet(path / (key + ".parquet"))
        date = "evaluation_date" if key == "metric_contributions" else "date"
        if key == "regime_assignments":
            assert len(source) == 13504
        expected = source[pd.to_datetime(source[date]) <= end]
        pd.testing.assert_frame_equal(pd.concat(parts).sort_index(), expected.sort_index(), check_exact=True)
    print(
        f"Local 139 eligible, 109 current, 30 without current, 13504 persisted assignments. Exact parity passed. Load {loaded-start:.3f}s, resolve {resolved-loaded:.3f}s"
    )


def main():
    if not __debug__:
        raise RuntimeError("Acceptance requires assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=Path(RUN + ".tar.gz"))
    parser.add_argument("--macro", type=Path, default=Path("artifacts/regime/runs") / RUN)
    parser.add_argument(
        "--local",
        type=Path,
        default=Path("artifacts/local_regime_production/runs/local_production_august_2026_r3_v1"),
    )
    args = parser.parse_args()
    before = inventory(args)
    try:
        check_macro(args, before)
        check_local(args.local)
    finally:
        assert inventory(args) == before, "Frozen inputs changed"
    print("Frozen input hashes unchanged")


if __name__ == "__main__":
    main()
