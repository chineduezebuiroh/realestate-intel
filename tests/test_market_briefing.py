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


def chart_case(dates, cutoff="2026-08-31", cohort=None):
    from types import SimpleNamespace
    from visualization.foundation import trajectory

    rows = pd.DataFrame(
        dict(
            date=pd.to_datetime(dates),
            demand_strength_score=0.1234567890123456,
            supply_pressure_score=-0.25,
            regime_strength=0.28,
            minor_regime="mid_recovery",
            major_regime="recovery",
        )
    )
    return SimpleNamespace(
        trajectory=trajectory(rows),
        current=None,
        cohort=cohort,
        context=SimpleNamespace(cutoff=pd.Timestamp(cutoff)),
    )


def test_calendar_boundaries_include_cutoff_and_leap_month():
    case = chart_case(["2023-01-31", "2023-02-28", "2024-01-31", "2024-02-29"], "2024-02-29")
    assert [[r.date for r in part] for part in segments(case, 13)] == [
        [pd.Timestamp("2023-02-28")],
        [pd.Timestamp("2024-01-31"), pd.Timestamp("2024-02-29")],
    ]
    months = pd.period_range("2016-08", "2026-08", freq="M").to_timestamp("M")
    case = chart_case(months)
    assert len(segments(case, 13)[0]) == 13
    assert len(segments(case, 120)[0]) == 120
    assert segments(case, 120)[0][0].date == pd.Timestamp("2016-09-30")


def test_history_only_cutoff_and_complete_table():
    from visualization.briefing import charts

    case = chart_case(["2016-08-31", "2016-09-30", "2025-07-31", "2025-08-31", "2026-05-31"])
    html = charts(case)
    wheel, rest = html.split("Historical trajectory")
    recent, full = rest.split("<details>")
    assert "Jul 2025" not in wheel and "May 2026" in wheel and wheel.count("<polyline") == 2
    assert 'class="current"' not in html
    assert "Aug 2016" not in recent and "Sep 2016" in recent and "Aug 2026" in recent
    assert "Complete history" in full and "2016-08" in full and "<svg" in full
    assert re.findall(r'<data value="([^"]+)"', full) == ["0.1234567890123456", "-0.25", "0.28"] * 5
    empty = charts(chart_case(["2015-04-30"]))
    assert "No classifications in this window" in empty
    assert "No classified observations in this window" in empty
    assert "2015-04" in empty.split("<details>")[1]


def test_both_charts_split_basis_change_and_missing_month():
    from visualization.briefing import charts

    case = chart_case(["2020-12-31", "2021-01-31", "2021-03-31"], "2021-04-30", "boundary_discontinuity")
    wheel, rest = charts(case).split("Historical trajectory")
    assert wheel.count("<polyline") == 3
    assert rest.count("<polyline") == 6
    assert "Jan 2021 → Mar 2021" in rest


def test_plane_fixed_scale_and_extremes():
    import math
    from visualization.briefing_charts import plane

    case = chart_case(["2026-07-31", "2026-08-31"])
    ordinary = plane(segments(case, 13), None)
    case.trajectory.loc[1, ["supply_pressure_score", "demand_strength_score"]] = [1, -1]
    extreme = plane(segments(case, 13), dict(supply_score=1, demand_score=-1))
    assert ordinary.split("<polyline")[0] == extreme.split("<polyline")[0]
    assert ordinary.split('points="')[1].split()[0] == extreme.split('points="')[1].split()[0]
    x, y = map(float, re.search(r'class="current" cx="([^"]+)" cy="([^"]+)"', extreme).groups())
    assert x == y and math.hypot(x, y) == pytest.approx(118, abs=0.01)
    assert x + 9 < 195 and y + 9 < 157
