"""Adapter for Local production v1. All displayed contributions are persisted rows."""

import numpy as np
import pandas as pd

from regime._05_dimension_scorer import _build_dimension_weights
from regime._06_axis_engine import _build_axis_weights
from regime.local_production import (
    load_config,
    MODEL,
    APPROVED_CONFIG_ID,
    config_identity,
    GEO_MANIFEST,
    reporting_coverage,
)
from visualization.foundation import COMMON, Market, read_run, trajectory

COVERAGE = "stage cohort geographies"
ALIGNED = "evaluation_date metric_date canonical_metric_key metric_age_days metric_score continuity_segment"
SCHEMAS = {
    **COMMON,
    "regime_assignments": COMMON["regime_assignments"] + " max_axis_age_days",
    "eligible_geographies": "geo_name",
    "geography_status": "geo_name eligible classified_at_cutoff ever_classified status",
    "continuity_cohorts": "cohort",
    "invalidation_windows": "canonical_metric_key invalid_from valid_from reason",
    "basis_carry_forward_suppression": ALIGNED,
    "aligned_metric_scores": ALIGNED,
    "source_metrics": "date canonical_metric_key value metric_origin",
    "derived_lineage": "date derived_metric_key component_metric_key component_source_date",
    "acs_mapping_lineage": "date canonical_metric_key native_geo_id zcta acs_vintage geography_vintage mapping_version continuity_status mapping_sha256",
    "features": "date canonical_metric_key feature_key raw_feature_value continuity_segment",
    "normalized_features": "date canonical_metric_key feature_key feature_score continuity_segment",
    "geometry": "date x_supply y_demand angle_degrees distance_to_boundary_degrees major_regime minor_regime",
    "dimension_contributions": "date dimension axis dimension_score dimension_weight effective_dimension_weight weighted_contribution",
    "metric_contributions": ALIGNED
    + " dimension metric_weight effective_metric_weight weighted_contribution",
    "feature_contributions": "date canonical_metric_key feature_key feature_score feature_weight effective_feature_weight weighted_contribution",
    "coverage_by_cohort": COVERAGE,
    "reporting_coverage_by_cohort": COVERAGE,
    "freshness_components": "date derived_metric_key component_metric_key component_age_days freshness_status",
    "freshness_derived": "date derived_metric_key derived_freshness_status governing_component_age_days",
}


def validate_scores(tables):
    """Validate persisted relationships without replacing any of their values."""
    aligned = tables["aligned_metric_scores"]
    aligned_keys = ["geo_id", "evaluation_date", "canonical_metric_key"]
    reference = aligned.set_index(aligned_keys, verify_integrity=True).sort_index()
    contributions = tables["metric_contributions"].set_index(aligned_keys, verify_integrity=True).sort_index()
    evidence = ["metric_date", "metric_score", "metric_age_days", "continuity_segment"]
    if not reference[evidence].equals(contributions[evidence]):
        raise ValueError("Metric contributions disagree with aligned evidence")
    if not aligned.metric_age_days.eq((aligned.evaluation_date - aligned.metric_date).dt.days).all():
        raise ValueError("Invalid metric age")
    raw = tables["metric_scores"].rename(columns={"date": "metric_date"})
    observed = aligned.merge(
        raw,
        on=["geo_id", "canonical_metric_key", "metric_date"],
        how="left",
        suffixes=("", "_raw"),
        validate="many_to_one",
    )
    if not observed.metric_score.eq(observed.metric_score_raw).all():
        raise ValueError("Missing or inconsistent native metric score")

    keys = ["geo_id", "date"]
    assignments = tables["regime_assignments"].set_index(keys)
    axes = tables["axis_scores"].pivot(index=keys, columns="axis", values="axis_score")
    if not set(axes.columns).issubset({"demand", "supply"}):
        raise ValueError("Unexpected Local axis")
    axes = axes.reindex(columns=["demand", "supply"])
    points = tables["coordinates"].set_index(keys)
    if points.index.has_duplicates or not assignments.index.sort_values().equals(points.index.sort_values()):
        raise ValueError("Inconsistent coordinates")
    geometry = tables["geometry"].set_index(keys, verify_integrity=True)
    if not axes.dropna().index.sort_values().equals(assignments.index.sort_values()):
        raise ValueError("Missing assignment for complete axes")
    if not geometry.index.sort_values().equals(points.index.sort_values()):
        raise ValueError("Inconsistent geometry coverage")
    for key in ("major_regime", "minor_regime"):
        if not assignments[key].eq(geometry[key].reindex(assignments.index)).all():
            raise ValueError("Inconsistent geometry labels")
    for axis, col, coord in (
        ("demand", "demand_strength_score", "y_demand"),
        ("supply", "supply_pressure_score", "x_supply"),
    ):
        values = assignments[col]
        if (
            not values.eq(axes[axis].reindex(values.index)).all()
            or not values.eq(points[coord].reindex(values.index)).all()
            or not values.eq(geometry[coord].reindex(values.index)).all()
        ):
            raise ValueError("Inconsistent axis scores")
    for level, parent, scores, child, date in (
        ("dimension", "axis", "axis_scores", "dimension", "date"),
        ("metric", "dimension", "dimension_scores", "canonical_metric_key", "evaluation_date"),
        ("feature", "canonical_metric_key", "metric_scores", "feature_key", "date"),
    ):
        rows = tables[level + "_contributions"]
        group = ["geo_id", date, parent]
        total = rows.groupby(group).weighted_contribution.sum()
        expected = tables[scores].set_index(keys + [parent])
        total.index.names = expected.index.names
        if (
            rows.duplicated(group + [child]).any()
            or rows[group + [child, level + "_weight"]].isna().any().any()
            or not np.allclose(
                rows.groupby(group)["effective_" + level + "_weight"].sum(), 1, rtol=0, atol=1e-12
            )
            or expected.index.has_duplicates
            or not total.index.sort_values().equals(expected.index.sort_values())
            or not np.allclose(
                total,
                expected[parent + "_score" if level != "feature" else "metric_score"].reindex(total.index),
                rtol=0,
                atol=1e-10,
            )
            or not np.allclose(
                rows.weighted_contribution,
                rows[level + "_score"] * rows["effective_" + level + "_weight"],
                rtol=0,
                atol=1e-12,
            )
        ):
            raise ValueError("Inconsistent " + level + " contributions")


def local_coverage(dimensions, metrics, axes, members):
    """Compare only current Local axis members with their persisted contributions."""
    available = {(r.axis, r.dimension): r.dimension_weight for r in dimensions.itertuples()}
    observed = {(r.dimension, r.canonical_metric_key): r.metric_weight for r in metrics.itertuples()}
    for actual, configured in ((available, axes), (observed, members)):
        if any(key not in configured or weight != configured[key] for key, weight in actual.items()):
            raise ValueError("Local contribution membership or configured weight mismatch")
    axis_coverage, missing = {}, {}
    for axis in ("demand", "supply"):
        configured = {d for a, d in axes if a == axis}
        present = {d for a, d in available if a == axis}
        if not present:
            raise ValueError(f"Classified Local market missing {axis} contributions")
        axis_coverage[axis] = dict(available=len(present), configured=len(configured),
                                   available_weight=sum(w for (a, _), w in available.items() if a == axis))
        if absent := sorted(configured - present):
            missing[axis] = absent
        for dimension in sorted(configured):
            expected = {key for d, key in members if d == dimension}
            actual = {key for d, key in observed if d == dimension}
            if bool(actual) != (dimension in present):
                raise ValueError(f"Inconsistent Local contribution coverage for {dimension}")
            if absent := sorted(expected - actual):
                missing[dimension + " metrics"] = absent
    return dict(axis_coverage=axis_coverage, unavailable=missing)


class LocalAdapter:
    def __init__(self, path, month, *, expected_manifest=None):
        ctx, tables = read_run(path, month, "local", SCHEMAS, expected_manifest=expected_manifest)
        self.context = ctx
        meta = ctx.metadata
        identity, hashes = config_identity()
        if (
            ctx.experiment_id != MODEL
            or meta["model_id"] != MODEL
            or meta["property_type_id"] != "all"
            or meta["historical_score_semantics"] != "full_snapshot_restated"
            or meta["point_in_time_reconstruction"] is not False
            or meta["reporting_month"] != month
            or meta["reporting_cutoff"] != str(ctx.cutoff.date())
            or meta["reporting_date"] != meta["reporting_cutoff"]
        ):
            raise ValueError("Local model or reporting context mismatch")
        if (
            identity != APPROVED_CONFIG_ID
            or meta["configuration_identity"] != identity
            or meta["config_hashes"] != hashes
        ):
            raise ValueError("Local configuration mismatch")
        config = load_config()
        self.axes = {(r.axis, r.dimension): r.dimension_weight
                     for r in _build_axis_weights(config).itertuples()}
        self.members = {(r.dimension, r.canonical_metric_key): r.metric_weight
                        for r in _build_dimension_weights(config, model="local").itertuples()}
        eligible = tables["eligible_geographies"].set_index("geo_id", verify_integrity=True)
        self.catalog = tables["geography_status"].set_index("geo_id", verify_integrity=True)
        cohorts = tables["continuity_cohorts"].set_index("geo_id", verify_integrity=True)
        manifest = pd.read_csv(GEO_MANIFEST, dtype=str)
        governed = manifest[manifest.level.eq("zip") & manifest.include_redfin.eq("1")].set_index("geo_slug")
        if (
            eligible.empty
            or set(eligible.index) != set(governed.index)
            or not eligible.geo_name.eq(governed.geo_name.reindex(eligible.index)).all()
            or not eligible.geo_name.sort_index().equals(self.catalog.geo_name.sort_index())
            or set(cohorts.index) != set(eligible.index)
            or self.catalog[["eligible", "classified_at_cutoff", "ever_classified", "status"]]
            .isna()
            .any()
            .any()
            or not self.catalog.eligible.eq(True).all()
        ):
            raise ValueError("Inconsistent eligible universe")
        self.catalog["cohort"] = cohorts.cohort
        for key, frame in tables.items():
            if "geo_id" not in frame:
                continue
            if not frame.geo_id.isin(eligible.index).all():
                raise ValueError("Non-local evidence in " + key)
            if "evaluation_date" in frame and (frame.metric_date > frame.evaluation_date).any():
                raise ValueError("Future metric evidence")
            if "component_source_date" in frame and (frame.component_source_date > frame.date).any():
                raise ValueError("Future component evidence")
            for date in ("evaluation_date", "date", "invalid_from"):
                if date in frame:
                    tables[key] = frame.loc[frame[date] <= ctx.cutoff].copy()
                    break
        windows = tables["invalidation_windows"]
        windows.loc[windows.valid_from > ctx.cutoff, "valid_from"] = pd.NaT
        validate_scores(tables)
        history = tables["regime_assignments"]
        ever = self.catalog.index.isin(history.geo_id)
        now = self.catalog.index.isin(history.loc[history.date.eq(ctx.cutoff), "geo_id"])
        if (
            not self.catalog.classified_at_cutoff.eq(now).all()
            or not self.catalog.ever_classified.eq(ever).all()
            or not self.catalog.status.eq(np.where(now, "classified", "insufficient_evidence")).all()
        ):
            raise ValueError("Inconsistent cutoff status")
        self.catalog["availability"] = np.select(
            [now, ever], ["current", "historical_only"], default="never_classified"
        )
        self.reporting_coverage = tables["reporting_coverage_by_cohort"]
        counts = reporting_coverage(
            tables["eligible_geographies"], tables, tables["continuity_cohorts"], ctx.cutoff
        )

        def sorted_counts(rows):
            return rows.sort_values(["stage", "cohort"]).reset_index(drop=True)

        if not sorted_counts(counts).equals(sorted_counts(self.reporting_coverage)):
            raise ValueError("Inconsistent reporting coverage")
        self._index = {
            key: (frame, frame.groupby("geo_id", sort=False).indices)
            for key, frame in tables.items()
            if "geo_id" in frame
        }

    def market(self, geo_id):
        info = self.catalog.loc[geo_id]
        frames = {
            key: frame.iloc[index.get(geo_id, [])].copy() for key, (frame, index) in self._index.items()
        }
        history = trajectory(frames.pop("regime_assignments"))
        current = None
        cutoff = self.context.cutoff
        if info.availability == "current":
            state = history.iloc[-1]
            current = dict(
                as_of_date=cutoff,
                major_regime=state.major_regime,
                minor_regime=state.minor_regime,
                demand_score=state.demand_strength_score,
                supply_score=state.supply_pressure_score,
                regime_strength=state.regime_strength,
                max_axis_age_days=state.max_axis_age_days,
            )
        dims = frames["dimension_contributions"]
        metrics = frames["metric_contributions"]
        fresh = {name: frames.pop(name) for name in ("freshness_components", "freshness_derived")}
        dims = dims[dims.date.eq(cutoff)]
        metrics = metrics[metrics.evaluation_date.eq(cutoff)]
        if current:
            fresh.update(local_coverage(dims, metrics, self.axes, self.members))
        return Market(
            self.context,
            geo_id,
            info.geo_name,
            info.availability,
            current,
            history,
            dims,
            metrics,
            frames,
            fresh,
            info.cohort,
        )
