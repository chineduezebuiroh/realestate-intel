"""Synthetic examples built by the production aligner, scorers and lineage writer."""
import json

import pandas as pd
import pytest

from regime._04_asof_aligner import align_metric_scores_asof, NATIONAL_GEO_ID
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.contribution_lineage import build_contribution_lineage
from regime.pipeline_runner import _config_hashes
from test_visualization_foundation import persist
from visualization.briefing import briefing
from visualization.macro import MacroAdapter, REGISTRIES
from visualization.regime_snapshot import render_snapshot

ANAHEIM = "anaheim_ca_metro_area__cbsa_metro"
GAP = "big_stone_gap_va_metro_area__cbsa_metro"
FRANKLIN = "franklin_city_county_va__county"
END = pd.Timestamp("2026-08-31")


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    observations = []
    def add(geo, key, score, date=END):
        observations.append((geo, date, key, score))

    add(NATIONAL_GEO_ID, "mortgage_30y", -.4)
    # National permit evidence must never be broadcast to a market.
    add(NATIONAL_GEO_ID, "permit_activity", -.9)
    add(NATIONAL_GEO_ID, "permit_intensity", .8)
    for geo in (ANAHEIM, GAP, FRANKLIN):
        add(geo, "median_sale_price", .2)
        add(geo, "active_inventory", .496667)
        if geo != GAP:
            add(geo, "labor_force", -.3)
        if geo != ANAHEIM:
            add(geo, "payment_burden", .1)
        if geo != FRANKLIN:
            add(geo, "permit_activity", .45, pd.Timestamp("2025-01-01"))
    add(FRANKLIN, "permit_intensity", .7, pd.Timestamp("2026-09-01"))
    metrics = pd.DataFrame(observations, columns=["geo_id", "date", "canonical_metric_key", "metric_score"])
    metrics = metrics.assign(feature_count=1, feature_weight_sum=1.,
                             min_feature_score=metrics.metric_score, max_feature_score=metrics.metric_score)
    aligned = align_metric_scores_asof(metrics)
    dims = score_dimensions(aligned)
    axes = score_axes(dims)
    coords = build_coordinates(axes)
    assignments = assign_regimes(assign_geometry(coords))
    empty = pd.DataFrame(columns=["feature_key", "feature_score", "geo_id", "date", "canonical_metric_key"])
    lineage = build_contribution_lineage(empty, aligned, dims)
    return persist(tmp_path_factory.mktemp("evidence") / "run", "production",
                   dict(pipeline_version="C4.3b_v1", config_hashes=_config_hashes(), synthetic_fixture=True),
                   dict(metric_scores=metrics, aligned_metric_scores=aligned, dimension_scores=dims,
                        axis_scores=axes, coordinates=coords, regime_assignments=assignments, **lineage))


@pytest.mark.parametrize("geo,missing,total", [(ANAHEIM, "affordability", .925), (GAP, "demand", .35)])
def test_partial_axis(run, geo, missing, total):
    adapter = MacroAdapter(run, "2026-08")
    market = adapter.market(geo, geo)
    rows = market.dimensions.query("axis == 'demand'")
    assert market.availability == "current"
    assert len(rows) == 3 and missing not in set(rows.dimension)
    assert rows.dimension_weight.sum() == pytest.approx(total)
    assert rows.effective_dimension_weight.sum() == pytest.approx(1)
    assert rows.weighted_contribution.sum() == pytest.approx(market.current["demand_score"], abs=1e-12)
    assert market.freshness["unavailable"]["demand"] == [missing]
    assert "Partial Demand coverage" in briefing(market)
    permit = market.metrics.query("canonical_metric_key == 'permit_activity'").iloc[0]
    assert permit.evidence_geo_id == geo and permit.metric_date == pd.Timestamp("2025-01-01")
    assert market.current["max_axis_age_days"] == (END - permit.metric_date).days
    # Five-table reconstruction must agree with actual production alignment and lineage.
    adapter.lineage = {}
    legacy = adapter.market(geo, geo)
    for key in ("dimensions", "metrics"):
        pd.testing.assert_frame_equal(getattr(market, key), getattr(legacy, key), atol=1e-12, rtol=0)


def test_franklin_and_static(run, tmp_path):
    adapter = MacroAdapter(run, "2026-08")
    market = adapter.market(FRANKLIN, "Franklin City County")
    supply = market.metrics.query("dimension == 'supply'")
    assert supply.canonical_metric_key.tolist() == ["active_inventory"]
    assert supply.metric_weight.tolist() == [.65]
    assert supply.effective_metric_weight.tolist() == [1.]
    assert supply.weighted_contribution.tolist() == [.496667]
    assert supply.metric_age_days.tolist() == [0]
    assert market.metrics.query("dimension == 'capital_markets'").evidence_geo_id.tolist() == [NATIONAL_GEO_ID]
    assert "Partial Supply Metrics coverage" in briefing(market)
    html, payload, snap = render_snapshot(run, ANAHEIM, "Synthetic", tmp_path, *REGISTRIES,
                                           reporting_month="2026-08")
    assert "Partial demand coverage" in html.read_text()
    assert "Unavailable at cutoff" in html.read_text()
    assert snap.current == adapter.market(ANAHEIM, ANAHEIM).current
    assert all(r["dimension_weight"] != r["effective_dimension_weight"]
               for r in json.loads(payload.read_text())["demand_drivers"])


@pytest.mark.parametrize("table,field", [
    ("axis_scores", "dimension_count"), ("axis_scores", "dimension_weight_sum"),
    ("axis_scores", "axis_score"), ("dimension_scores", "metric_count"),
    ("dimension_scores", "metric_weight_sum"), ("dimension_scores", "max_metric_age_days"),
    ("coordinates", "x_supply"), ("regime_assignments", "demand_strength_score"),
    ("aligned_metric_scores", "metric_age_days"), ("aligned_metric_scores", "metric_score"),
    ("dimension_contributions", "effective_weight"), ("metric_contributions", "weighted_contribution"),
    ("metric_contributions", "duplicate"), ("dimension_scores", "missing"),
    ("aligned_metric_scores", "missing"), ("metric_scores", "duplicate"),
])
def test_inconsistent_evidence_fails(run, table, field):
    adapter = MacroAdapter(run, "2026-08")
    source = adapter.tables if table in adapter.tables else adapter.lineage
    frame = source[table]
    when = "evaluation_date" if "evaluation_date" in frame else "date"
    idx = frame.index[frame.geo_id.eq(ANAHEIM) & frame[when].eq(END)][0]
    if field == "duplicate":
        source[table] = pd.concat([frame, frame.loc[[idx]]])
    elif field == "missing":
        source[table] = frame.drop(idx)
    else:
        frame.loc[idx, field] += 1
    with pytest.raises(ValueError):
        adapter.market(ANAHEIM, ANAHEIM)


def test_exhaustive_audit_continues_after_errors(run, capsys):
    from scripts.check_macro_universe import audit, hashes
    from visualization.discovery import inventory, read_rows, GEO_MANIFEST

    before = hashes(run)
    adapter = MacroAdapter(run, "2026-08")
    rows = inventory(adapter, [], read_rows(GEO_MANIFEST))
    assert not audit(adapter, rows)
    capsys.readouterr()
    scores = adapter.tables["axis_scores"]
    scores.loc[scores.geo_id.isin([ANAHEIM, GAP]), "dimension_count"] += 1
    failures = audit(adapter, rows)
    assert {f[0] for f in failures} == {ANAHEIM, GAP}
    output = capsys.readouterr().out
    assert f"OK {FRANKLIN}" in output and "Attempted 3 resolved 1 failed 2" in output
    assert hashes(run) == before


def test_metric_gap_with_all_dimensions_stays_partial(run):
    from visualization.briefing import completeness

    adapter = MacroAdapter(run, "2026-08")
    market = adapter.market(FRANKLIN, "Franklin")
    assert completeness(market) == "partial"
    header = briefing(market).split("</section>")[0]
    for text in ("4 of 4 dimensions", "2 of 2 dimensions", "Partial evidence",
                 "Permit Activity", "Permit Intensity", "Currently classified"):
        assert text in header
    anaheim = briefing(adapter.market(ANAHEIM, "Anaheim")).split("</section>")[0]
    assert "3 of 4 dimensions" in anaheim and "0.925" in anaheim
    assert "Missing Affordability" in anaheim and "Payment Burden" in anaheim
    gap = briefing(adapter.market(GAP, "Big Stone Gap")).split("</section>")[0]
    assert "Labor demand" in gap and "0.35" in gap
