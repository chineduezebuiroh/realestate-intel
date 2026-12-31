"""Independent August inventory gate. Run after accept_visualization_august."""

from collections import Counter
import json
from pathlib import Path
import sys

import pandas as pd


def reconcile(macro, local, workspace, cutoff, *, frozen=False):
    """Compare raw Parquet ID sets to the actual embedded offline catalog."""
    manifest = pd.read_csv("config/geo_manifest.generated.csv", dtype=str)
    levels = manifest.set_index("geo_slug", verify_integrity=True).level
    assert levels.index.notna().all()
    for field in ("redfin_code", "census_code"):
        assert not manifest.dropna(subset=[field]).duplicated(["level", field]).any()

    def read(run, table):
        rows = pd.read_parquet(run / f"{table}.parquet", columns=["geo_id", "date"])
        rows["date"] = pd.to_datetime(rows.date)
        assert rows.date.notna().all()
        rows = rows[rows.date <= cutoff]
        assert rows.geo_id.notna().all() and rows.geo_id.isin(levels.index).all(), table
        return rows

    eligible = pd.read_parquet(local / "eligible_geographies.parquet", columns=["geo_id"]).geo_id
    assert eligible.is_unique and len(eligible) == 139 and levels.loc[list(eligible)].eq("zip").all()
    local_ids = set(eligible)
    represented = set()
    expected = {"county": 163, "cbsa_metro": 64}
    support = {"zip": 120, "state": 5, "nation": 1}
    for table in ("regime_assignments", "coordinates", "axis_scores", "dimension_scores", "metric_scores"):
        rows = read(macro, table)
        ids = set(rows.geo_id)
        counts = Counter(levels.loc[sorted(ids)])
        print(table, len(ids), dict(counts))
        if table == "metric_scores":
            assert counts == expected | support, counts
            assert len(ids & local_ids) == 120
            print("Governed metric evidence outside Macro presentation", support)
        else:
            assert counts == expected, counts
        represented.update(key for key in ids if levels[key] in expected)
        if table == "regime_assignments":
            macro_current = set(rows.loc[rows.date.eq(cutoff), "geo_id"])

    assert represented.isdisjoint(local_ids) and len(represented) == 227
    local_rows = read(local, "regime_assignments")
    local_current = set(local_rows.loc[local_rows.date.eq(cutoff), "geo_id"])
    assert local_current <= local_ids
    html = workspace.read_text(encoding="utf-8")
    records, _ = json.JSONDecoder().raw_decode(html.split("const markets = ", 1)[1])
    assert len(records) == 366 and {m["id"] for m in records} == represented | local_ids
    labels = {"county": "County", "cbsa_metro": "CBSA metro", "zip": "ZIP"}
    assert all(m["level"] == labels[levels[m["id"]]] for m in records)
    for model, ids, current in (("Macro", represented, macro_current), ("Local", local_ids, local_current)):
        group = [m for m in records if m["model"] == model]
        assert {m["id"] for m in group} == ids
        assert {m["id"] for m in group if m["current"]} == current
        assert all(m["cutoff"] == str(cutoff.date()) for m in group)
        print(model, len(ids), "current", len(current), "without current", len(ids - current))
    for level, label in labels.items():
        group = [m for m in records if m["level"] == label]
        counts = Counter(m["completeness"] for m in group)
        print(label, "driver completeness", dict(counts))
        for m in group:
            state = m["completeness"]
            assert f'class="completeness {state}"' in m["page"], m["id"]
            if m["current"]:
                assert state in {"complete", "partial"}, m["id"]
            else:
                assert state == ("unknown" if m["evidence"] else "unavailable"), m["id"]
        if frozen and level in expected:
            # Observed August acceptance counts, never used to generate a market state.
            assert all(m["current"] for m in group)
            assert counts["partial"] == {"county": 1, "cbsa_metro": 27}[level], counts
            if level == "county":
                assert [m["id"] for m in group if m["completeness"] == "partial"] == [
                    "franklin_city_county_va__county"]
    for level in expected:
        keys = sorted(key for key in represented if levels[key] == level)
        print(level, len(keys), "current", len(macro_current.intersection(keys)), *keys)
    return len(local_current)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    macro, local, workspace = map(Path, sys.argv[1:])
    local_current = reconcile(macro, local, workspace, pd.Timestamp("2026-08-31"), frozen=True)
    assert local_current == 109
