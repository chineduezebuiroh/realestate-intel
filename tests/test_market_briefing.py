"""Offline review cases built exclusively from synthetic engine fixtures."""

from dataclasses import replace
import re
import pandas as pd
import pytest

from regime.artifacts import RegimeArtifactStore
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from scripts.build_market_briefing import build
from test_visualization_foundation import local_run, macro_fixture, MONTH, END, hashes
from visualization.briefing import briefing, drivers
from visualization.briefing_charts import segments


@pytest.fixture(scope="module")
def macro_run(tmp_path_factory):
    # Smoke 107 intentionally sets arbitrary phase labels. For visual review
    # give the synthetic path governed geometry and a reconciled endpoint.
    run = macro_fixture(tmp_path_factory.mktemp("macro"))
    store = RegimeArtifactStore(run.parent)
    dims = store.read_dataframe(run.name, "dimension_scores")
    last = score_axes(dims[dims.date.eq(END)].assign(max_metric_age_days=0))
    axes = store.read_dataframe(run.name, "axis_scores")
    axes = axes[axes.date.ne(END)].assign(max_dimension_age_days=0)
    axes = pd.concat([axes, last], ignore_index=True)
    coords = build_coordinates(axes)
    for key, frame in [
        ("axis_scores", axes),
        ("coordinates", coords),
        ("regime_assignments", assign_regimes(assign_geometry(coords))),
    ]:
        store.write_dataframe(run.name, key, frame, allow_overwrite=True)
    return run


def test_offline_preview(tmp_path, macro_run, local_run):
    before = hashes(macro_run) | hashes(local_run)

    def write(path, **kwargs):
        return build(macro_run, local_run, MONTH, path, synthetic=True, **kwargs)

    output = tmp_path / "briefing.html"
    macro, current, old, never = write(output)
    write(tmp_path / "again.html")
    assert output.read_bytes() == (tmp_path / "again.html").read_bytes()
    html = output.read_text()
    assert "Synthetic fixtures" in html and html.count("Full-snapshot restated history") == 4
    assert "https://" not in html and "http://" not in html
    assert current.geo_id.startswith("20019_") and old.geo_id.startswith("20020_")
    assert "Currently classified" in briefing(current)
    assert "Historical classification only" in briefing(old)
    assert "Never classified" in briefing(never)
    assert 'class="current"' in briefing(current)
    assert 'class="current"' not in briefing(old) + briefing(never)
    assert "Last assignment" in briefing(old) and "No classified observations" in briefing(never)
    assert "Gaps between observations" in briefing(current)
    assert "ACS geography basis changed" in briefing(old)
    assert "Persisted Local" in drivers(current) and "Reconciled Macro" in drivers(macro)
    for market in (macro, current, old, never):
        page = briefing(market)
        assert market.context.manifest_sha256 in page
        assert "2025-08-31" in page and "2025-09" not in page
        if market.current:
            for key in ("demand_score", "supply_score", "regime_strength"):
                assert f'value="{market.current[key]!s}"' in page
            demand, supply = drivers(market).split("<summary>Supply")
            assert "Affordability" in demand and "Affordability" not in supply
            assert "Active Inventory" in supply and "Active Inventory" not in demand
            assert ("Capital Markets" in demand and "Capital Markets" in supply) == (market is macro)
            for axis, section in (("demand", demand), ("supply", supply)):
                expected = []
                for d in (
                    market.dimensions[market.dimensions.axis.eq(axis)].sort_values("dimension").itertuples()
                ):
                    expected.extend(
                        [
                            d.dimension_score,
                            d.dimension_weight,
                            d.effective_dimension_weight,
                            d.weighted_contribution,
                        ]
                    )
                    for r in (
                        market.metrics[market.metrics.dimension.eq(d.dimension)]
                        .sort_values("canonical_metric_key")
                        .itertuples()
                    ):
                        expected.extend(
                            [
                                r.metric_score,
                                r.metric_weight,
                                r.effective_metric_weight,
                                r.weighted_contribution,
                            ]
                        )
                assert re.findall(r'<data value="([^"]+)"', section) == [repr(float(x)) for x in expected]
    assert len(segments(current)) >= 2
    crossing = replace(
        old,
        trajectory=pd.DataFrame(
            {"date": pd.to_datetime(["2020-12-31", "2021-01-31"]), "gap_before": [False, False]}
        ),
    )
    assert len(segments(crossing)) == 2
    with pytest.raises(FileExistsError):
        write(output)
    with pytest.raises(ValueError, match="immutable"):
        write(local_run / "nested" / "preview.html")
    with pytest.raises(ValueError, match="Manifest identity"):
        write(tmp_path / "bad.html", macro_manifest="wrong")
    assert before == hashes(macro_run) | hashes(local_run)
