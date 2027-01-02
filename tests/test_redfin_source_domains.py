"""Offline schema, contribution and seven-family domain checks."""
import json

import pandas as pd
import pytest

from sources.redfin.governance import FAMILIES, FAMILY_FILENAME_TOKENS, METRICS, GovernanceError
from sources.redfin.ingest import _source_to_long, register_drop
from sources.redfin.validate import (
    inspect_raw, read_raw, validate_canonical_domains, validate_drop,
)

PERCENT = "PERCENT OFF MARKET IN TWO WEEKS (%)"
COUNT = "OFF MARKET IN TWO WEEKS"
METRIC = "percent_off_market_in_two_weeks"
RATIO = "average_sale_to_list_ratio"
SHARE = "share_sold_above_original_list"


def observation():
    return {**dict.fromkeys(METRICS, 10), RATIO: 100, "period_end": "2024-01-31",
            "region_id": 1, "is_seasonally_adjusted": False}


@pytest.mark.parametrize("columns", [
    {PERCENT: 46.57}, {PERCENT: 46.57, COUNT: 3466}, {COUNT: 3466, PERCENT: 46.57},
])
def test_semantic_selection(tmp_path, columns):
    path = tmp_path / "states.csv"
    row = observation()
    del row[METRIC]
    pd.DataFrame([{**row, **columns, "NEW FIELD": 900}]).to_csv(path, index=False)
    report = inspect_raw(path)
    assert report["metric_domains"][METRIC]["actual_max"] == 46.57
    assert "NEW FIELD" in report["ungoverned_columns"]
    mapping = pd.DataFrame([dict(geo_id="state", redfin_code="1", level="state")])
    facts = _source_to_long(path, 1, "state", mapping)
    assert set(facts.metric_id) == METRICS
    assert facts.loc[facts.metric_id == METRIC, "value"].tolist() == [46.57]
    facts.loc[facts.metric_id == METRIC, "value"] = 3466
    with pytest.raises(GovernanceError, match="source-domain"):
        validate_canonical_domains(facts)


@pytest.mark.parametrize("headers", [[COUNT], [PERCENT, PERCENT], [PERCENT, METRIC],
                                     [RATIO, "avg_sale_to_list"]])
def test_bad_headers(tmp_path, headers):
    path = tmp_path / "county.csv"
    path.write_text(",".join(headers) + "\n")
    for check in (inspect_raw, read_raw):
        with pytest.raises(GovernanceError, match="count without|competing"):
            check(path)


def drop(tmp_path, change):
    folder = tmp_path / "drops/2024-01"
    folder.mkdir(parents=True)
    for family in FAMILIES:
        row = observation()
        if family == "county":
            row.update({RATIO: 49.98, "region_id": 1566, **change})
        if family == "state":
            row.update({SHARE: -3.05, "region_id": 20, "is_seasonally_adjusted": True})
        pd.DataFrame([row]).to_csv(folder / (FAMILY_FILENAME_TOKENS[family][0]+".csv"), index=False)
    register_drop("2024-01", tmp_path)
    manifest = tmp_path / "geo.csv"
    pd.DataFrame([dict(level=f, geo_slug=f, include_redfin=1, redfin_code=1)
                  for f in ("county", "state", "nation")]).to_csv(manifest, index=False)
    return validate_drop("2024-01", tmp_path, manifest)


@pytest.mark.parametrize("change,reason", [
    ({}, "unmapped_region"),
    ({"region_id": 1, "property_type": "Condo"}, "excluded_property_type"),
    ({"region_id": 1, "is_seasonally_adjusted": True}, "seasonally_adjusted"),
])
def test_excluded(tmp_path, change, reason):
    report = drop(tmp_path, change)["raw_diagnostics"]
    assert set(report) == set(FAMILIES)
    assert report["county"]["breaches"][0]["reason"] == reason
    assert report["state"]["breaches"][0]["raw_value"] == "-3.05"
    assert sum(len(x["breaches"]) for x in report.values()) == 2


@pytest.mark.parametrize("change,expected", [
    ({"region_id": 1}, "eligible"),
    ({"region_id": None}, "unknown"),
    ({"region_id": "broken"}, "unknown"),
    ({"region_id": 1, "property_type": "?"}, "unknown"),
    ({"region_id": 1, SHARE: -3.05, RATIO: 100}, "eligible"),
    ({"region_id": 1, "is_seasonally_adjusted": "maybe"}, "unknown"),
])
def test_blocking_is_aggregated(tmp_path, change, expected):
    with pytest.raises(GovernanceError, match="source-domain") as error:
        drop(tmp_path, change)
    report = json.loads(str(error.value).split(": ", 1)[1])
    assert set(report) == set(FAMILIES)
    assert report["county"]["breaches"][0]["eligibility"] == expected
    assert report["state"]["breaches"][0]["eligibility"] == "excluded"
