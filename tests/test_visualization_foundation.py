import json
import shutil
from time import perf_counter
import pandas as pd
import pytest

from regime.artifacts import RegimeArtifactStore
from regime.local_engine import calculate
from regime.local_production import MODEL, config_identity, geography_status, load_config, reporting_coverage
from regime.pipeline_runner import _config_hashes
from regime.serving_input import sha256_file
from scripts.build_macro_regime_site import build
from test_local_lb1 import synthetic
from test_macro_reporting_month import smoke
from visualization.local import LocalAdapter
from visualization.macro import MacroAdapter
from visualization.regime_snapshot import REQUIRED_ARTIFACTS, resolve_snapshot

MONTH = "2025-08"
END = pd.Timestamp("2025-08-31")


def persist(path, model, meta, frames):
    store = RegimeArtifactStore(path.parent)
    store.initialize_run(path.name, experiment_id=model, metadata=meta)
    for name, rows in frames.items():
        store.write_dataframe(path.name, name, rows)
    store.update_manifest(path.name, status="complete")
    return path


@pytest.fixture(scope="module")
def local_run(tmp_path_factory):
    path = tmp_path_factory.mktemp("runs") / "local"
    source, review = synthetic()
    first, second, third, _ = review.geo_id
    geo = pd.read_csv("config/geo_manifest.generated.csv", dtype=str)
    eligible = geo[geo.level.eq("zip") & geo.include_redfin.eq("1")][["geo_slug", "geo_name"]].rename(
        columns={"geo_slug": "geo_id"}
    )
    review = eligible[["geo_id"]].merge(review, how="left").fillna({"cohort": "never_matched"})
    source = source[~(source.geo_id.eq(second) & source.date.ge("2024-01-01")) & ~source.geo_id.eq(third)]
    tables = calculate(
        eligible,
        source,
        review,
        load_config(),
        normalization_path="config/local_production_v1/normalization_registry.csv",
    )
    for key in (
        "regime_assignments",
        "geometry",
        "coordinates",
        "dimension_scores",
        "axis_scores",
        "dimension_contributions",
        "metric_contributions",
        "aligned_metric_scores",
    ):
        f = tables[key]
        dates = f["evaluation_date"] if "evaluation_date" in f else f.date
        tables[key] = f[
            ~(f.geo_id.eq(first) & dates.eq("2025-04-30")) & ~(f.geo_id.eq(second) & dates.ge("2024-01-01"))
        ]
    history = tables["regime_assignments"]
    tables["geography_status"] = geography_status(eligible, history, END)
    tables["reporting_coverage_by_cohort"] = reporting_coverage(eligible, tables, review, END)
    tables["acs_mapping_lineage"] = source[source.canonical_metric_key.eq("population")].assign(
        native_geo_id="native",
        zcta=lambda f: f.geo_id.str[:5],
        acs_vintage=lambda f: f.date.dt.year,
        geography_vintage=2020,
        mapping_version="fixture",
        continuity_status="verified",
        mapping_sha256="a" * 64,
    )
    identity, hashes = config_identity()
    meta = dict(
        synthetic_fixture=True,
        model_id=MODEL,
        configuration_identity=identity,
        config_hashes=hashes,
        property_type_id="all",
        reporting_month=MONTH,
        reporting_date=str(END.date()),
        reporting_cutoff=str(END.date()),
        historical_score_semantics="full_snapshot_restated",
        point_in_time_reconstruction=False,
    )
    return persist(path, MODEL, meta, tables)


def hashes(path):
    return {p: sha256_file(p) for p in path.rglob("*") if p.is_file()}


def test_local_contract(local_run, monkeypatch):
    before = hashes(local_run)
    reads = []
    read = pd.read_parquet

    def counted(path, **kw):
        reads.append(path)
        return read(path, **kw)

    monkeypatch.setattr(pd, "read_parquet", counted)
    start = perf_counter()
    adapter = LocalAdapter(local_run, MONTH, expected_manifest=before[local_run / "manifest.json"])
    loaded = perf_counter()
    markets = {g: adapter.market(g) for g in adapter.catalog.index}
    assert len(markets) == 139
    first, old, never = [markets[k + "_district_of_columbia_dc__zip"] for k in ("20019", "20020", "20002")]
    print(f"load={loaded-start:.3f}s 139 markets={perf_counter()-loaded:.3f}s reads={len(reads)}")
    assert len(reads) == len(set(reads)) == 24
    assert first.current["as_of_date"] == END
    assert first.current["demand_score"] == first.trajectory.iloc[-1].demand_strength_score
    assert first.current["supply_score"] == first.trajectory.iloc[-1].supply_pressure_score
    assert first.metrics.metric_date.le(first.metrics.evaluation_date).all()
    assert first.metrics.evaluation_date.eq(END).all()
    assert first.evidence["invalidation_windows"].invalid_from.le(END).all()
    assert first.context.manifest_sha256 == before[local_run / "manifest.json"]
    assert first.availability == "current" and first.trajectory.gap_before.any()
    assert old.availability == "historical_only" and old.current is None
    assert old.cohort == "boundary_discontinuity"
    assert never.availability == "never_classified" and never.current is None
    assert first.context.metadata["historical_score_semantics"] == "full_snapshot_restated"
    assert first.evidence["acs_mapping_lineage"].native_geo_id.eq("native").all()
    assert not first.freshness["freshness_components"].empty
    assert first.evidence["derived_lineage"].component_source_date.max() <= END
    for frame in first.evidence.values():
        assert frame.geo_id.eq(first.geo_id).all()
        if "date" in frame:
            assert frame.date.le(END).all()
    for key, frame, col in [
        ("dimension_contributions", first.dimensions, "date"),
        ("metric_contributions", first.metrics, "evaluation_date"),
    ]:
        full = read(local_run / (key + ".parquet"))
        pd.testing.assert_frame_equal(
            frame, full[full.geo_id.eq(first.geo_id) & full[col].eq(END)], check_exact=True
        )
    assert hashes(local_run) == before


@pytest.mark.parametrize(
    "failure",
    [
        "hash",
        "binding",
        "config",
        "missing",
        "model",
        "schema",
        "foreign",
        "status",
        "contribution",
        "cutoff",
        "pin",
    ],
)
def test_reject_invalid(local_run, tmp_path, failure):
    run = shutil.copytree(local_run, tmp_path / "local")
    path = run / "manifest.json"
    manifest = json.loads(path.read_text())
    if failure == "hash":
        (run / "features.parquet").write_bytes(b"invalid")
    if failure == "binding":
        manifest["artifacts"]["features"]["relative_path"] = "../features.parquet"
    if failure == "missing":
        del manifest["artifacts"]["geometry"]
    if failure == "config":
        manifest["metadata"]["configuration_identity"] = "wrong"
    if failure == "model":
        manifest["experiment_id"] = "macro"
    path.write_text(json.dumps(manifest))
    if failure in ("schema", "foreign", "status", "contribution"):
        key = {
            "schema": "coordinates",
            "foreign": "source_metrics",
            "status": "geography_status",
            "contribution": "metric_contributions",
        }[failure]
        store = RegimeArtifactStore(tmp_path)
        rows = store.read_dataframe("local", key)
        if failure == "schema":
            rows = rows.drop(columns="x_supply")
        if failure == "foreign":
            rows.loc[0, "geo_id"] = "united_states__nation"
        if failure == "status":
            rows.loc[0, "classified_at_cutoff"] = not rows.loc[0, "classified_at_cutoff"]
        if failure == "contribution":
            rows.loc[0, "weighted_contribution"] = 42.0
        store.write_dataframe("local", key, rows, allow_overwrite=True)
    with pytest.raises(ValueError):
        LocalAdapter(
            run,
            "2025-09" if failure == "cutoff" else MONTH,
            expected_manifest="wrong" if failure == "pin" else None,
        )


def macro_fixture(tmp_path):
    run = tmp_path / "preview"
    run.mkdir()
    registries = [
        tmp_path / name
        for name in ("axis_registry.csv", "metric_dimension_registry.csv", "source_metric_registry.csv")
    ]
    smoke._fixture(run, *registries)
    frames = {name[:-8]: pd.read_parquet(run / name) for name in REQUIRED_ARTIFACTS}
    frames["regime_assignments"]["regime_type"] = "macro"
    metrics = frames["metric_scores"]
    metrics.loc[metrics.canonical_metric_key.eq("mortgage_30y"), "geo_id"] = "united_states__nation"
    # Match current Supply membership (0.65 inventory, 0.30 permits and missing intensity).
    supply = frames["dimension_scores"].query("dimension == 'supply'").dimension_score.to_numpy()
    metrics.loc[metrics.canonical_metric_key.eq("active_inventory"), "metric_score"] = (
        supply * 0.95 - 0.03
    ) / 0.65
    return persist(
        tmp_path / "macro",
        "production",
        dict(pipeline_version="C4.3b_v1", config_hashes=_config_hashes(), synthetic_fixture=True),
        frames,
    )


def test_macro_adapter(tmp_path):
    path = macro_fixture(tmp_path)
    registries = [
        tmp_path / name
        for name in ("axis_registry.csv", "metric_dimension_registry.csv", "source_metric_registry.csv")
    ]
    from visualization.macro import REGISTRIES

    original = resolve_snapshot(path, smoke.GEO_ID, *REGISTRIES, reporting_month=MONTH)
    adapter = MacroAdapter(path, MONTH)
    market = adapter.market(smoke.GEO_ID, "DC")
    assert market.current == original.current and market.freshness == original.freshness
    assert (
        market.metrics.set_index("canonical_metric_key").loc["mortgage_30y", "evidence_geo_id"]
        == "united_states__nation"
    )
    assert market.trajectory.date.max() == END
    for key, rows in adapter.snapshot(smoke.GEO_ID).drivers.items():
        pd.testing.assert_frame_equal(rows, original.drivers[key], check_exact=True)
    with pytest.raises(ValueError, match="registry"):
        adapter.snapshot(smoke.GEO_ID, registries)
    with pytest.raises(ValueError, match="unavailable"):
        MacroAdapter(path, "2030-01").market(smoke.GEO_ID, "DC")
    before = hashes(path)
    for output in (tmp_path, path, path / "child"):
        with pytest.raises(ValueError, match="outside"):
            build(path, output, reporting_month=MONTH)
    build(path, tmp_path / "site", reporting_month=MONTH)
    assert hashes(path) == before
    manifest = path / "manifest.json"
    data = json.loads(manifest.read_text())
    data["metadata"]["config_hashes"]["config/axis_registry.csv"] = "wrong"
    manifest.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="configuration"):
        MacroAdapter(path, MONTH)
