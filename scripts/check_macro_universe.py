"""Read-only full-universe driver audit against the pinned August Macro run."""

import argparse
from collections import Counter
from pathlib import Path

import pandas as pd

from regime.serving_input import sha256_file
from scripts.accept_visualization_august import MONTH, RUN
from visualization.discovery import GEO_MANIFEST, inventory, read_rows
from visualization.macro import MacroAdapter
from visualization.macro_evidence import NATIONAL_GEO_ID, check_number

PIN = "aab566629e89609da5d2df38b6c6e4512affaee67211be9b78bea6513da64ffc"
FRANKLIN = "franklin_city_county_va__county"


def hashes(path):
    return {p.relative_to(path): sha256_file(p) for p in path.rglob("*") if p.is_file()}


def franklin_evidence(adapter):
    """Expose what was present, selected and attributed even on a failed snapshot."""
    keys = {"active_inventory", "permit_activity", "permit_intensity"}
    for name in ("metric_scores", "aligned_metric_scores", "metric_contributions"):
        frame = adapter.tables.get(name, adapter.lineage.get(name))
        if frame is None:
            print(FRANKLIN, name, "not persisted")
            continue
        selected = frame[frame.geo_id.isin([FRANKLIN, NATIONAL_GEO_ID])
                         & frame.canonical_metric_key.isin(keys)]
        if name == "metric_scores":
            selected = selected[selected.date.le(adapter.context.cutoff)].sort_values("date")
            selected = selected.groupby(["geo_id", "canonical_metric_key"]).tail(1)
        print(FRANKLIN, name, selected.to_dict("records"))


def verify_market(adapter, key, name):
    market = adapter.catalog_market(key, name)
    cutoff = adapter.context.cutoff

    def at(table):
        rows = adapter.tables[table]
        return rows[rows.geo_id.eq(key) & rows.date.eq(cutoff)]

    assignments = at("regime_assignments")
    if assignments.empty:
        if market.current is not None or not at("coordinates").empty:
            raise ValueError("Missing assignment with current state or persisted coordinates")
        return market
    actual = market.current
    assignment = assignments.iloc[0]
    point = at("coordinates").iloc[0]
    for field in ("major_regime", "minor_regime", "regime_strength", "max_axis_age_days"):
        if actual[field] != assignment[field]:
            raise ValueError(f"Assignment mismatch: {field}")
    if actual["as_of_date"] != cutoff or actual["max_axis_age_days"] != market.metrics.metric_age_days.max():
        raise ValueError("Reporting cutoff or oldest input mismatch")
    if not (cutoff - market.metrics.metric_date).dt.days.eq(market.metrics.metric_age_days).all():
        raise ValueError("Incorrect contributing observation dates")
    for axis, coord, score in (("demand", "y_demand", "demand_strength_score"),
                               ("supply", "x_supply", "supply_pressure_score")):
        parent = at("axis_scores").set_index("axis").loc[axis]
        if not (actual[axis + "_score"] == point[coord] == assignment[score] == parent.axis_score):
            raise ValueError(f"Coordinate mismatch: {axis}")
        dims = market.dimensions[market.dimensions.axis.eq(axis)]
        if len(dims) != parent.dimension_count:
            raise ValueError(f"Dimension count mismatch: {axis}")
        check_number(parent.dimension_weight_sum, dims.dimension_weight.sum(), axis)
        check_number(1., dims.effective_dimension_weight.sum(), axis)
        check_number(parent.axis_score, dims.weighted_contribution.sum(), axis)
        for d in dims.itertuples():
            persisted = at("dimension_scores").set_index("dimension").loc[d.dimension]
            rows = market.metrics[market.metrics.dimension.eq(d.dimension)]
            if (persisted.dimension_score != d.dimension_score or persisted.metric_count != len(rows)
                    or persisted.max_metric_age_days != rows.metric_age_days.max()):
                raise ValueError(f"Dimension evidence mismatch: {d.dimension}")
            check_number(persisted.metric_weight_sum, rows.metric_weight.sum(), d.dimension)
            check_number(1., rows.effective_metric_weight.sum(), d.dimension)
            check_number(d.dimension_score, rows.weighted_contribution.sum(), d.dimension)
    return market


def audit(adapter, rows):
    failures = []
    counts = Counter()
    print("Cutoff", adapter.context.cutoff.date(), "persisted lineage", sorted(adapter.lineage))
    for row in rows:
        key = row["geo_slug"]
        try:
            if key == FRANKLIN:
                franklin_evidence(adapter)
            market = verify_market(adapter, key, row["geo_name"])
            counts[row["level"], market.availability] += 1
            if market.current:
                print("OK", key, market.current["minor_regime"], market.current["supply_score"],
                      market.current["demand_score"], "unavailable", market.freshness["unavailable"])
            else:
                print("OK", key, market.availability)
        except Exception as error:
            failures.append((key, type(error).__name__, str(error)))
            print("FAIL", *failures[-1])
    print("Attempted", len(rows), "resolved", sum(counts.values()), "failed", len(failures), dict(counts))
    return failures


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--macro", type=Path, default=Path("artifacts/regime/runs") / RUN)
    path = cli.parse_args().macro
    before = hashes(path)
    try:
        adapter = MacroAdapter(path, MONTH, expected_manifest=PIN)
        rows = inventory(adapter, [], read_rows(GEO_MANIFEST))
        failures = audit(adapter, rows)
        if Counter(r["level"] for r in rows) != {"county": 163, "cbsa_metro": 64}:
            raise SystemExit("Unexpected August Macro inventory")
        if failures:
            raise SystemExit(f"{len(failures)} unresolved markets")
    finally:
        if before != hashes(path):
            raise SystemExit("Macro inputs changed during diagnostic")
    print("August Macro presentation fidelity and immutable inputs PASS")


if __name__ == "__main__":
    main()
