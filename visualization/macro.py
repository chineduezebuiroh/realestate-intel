"""Manifest-backed Macro projection using the original v0.3 numerical resolver."""

from pathlib import Path
import pandas as pd
from regime.pipeline_runner import _config_hashes
from regime.serving_input import sha256_file
from visualization.macro_evidence import NATIONAL_GEO_ID, read_lineage
from visualization.foundation import COMMON, Market, read_run, trajectory

REGISTRIES = tuple(
    Path("config") / name
    for name in ("axis_registry.csv", "metric_dimension_registry.csv", "source_metric_registry.csv")
)


class MacroAdapter:
    def __init__(self, path, month, *, expected_manifest=None):
        self.context, self.tables = read_run(
            path, month, "macro", COMMON, expected_manifest=expected_manifest
        )
        meta = self.context.metadata
        if meta["pipeline_version"] != "C4.3b_v1" or not self.context.experiment_id:
            raise ValueError("Macro model mismatch")
        if meta["config_hashes"] != _config_hashes():
            raise ValueError("Macro configuration mismatch")
        self.lineage = read_lineage(path, self.context.cutoff, verified_manifest=self.context.manifest_sha256)
        self._indexed_metrics = None
        self.path = path
        self.month = month

    def snapshot(self, geo_id, registries=REGISTRIES):
        from visualization.regime_snapshot import resolve_snapshot

        for supplied, expected in zip(registries, REGISTRIES, strict=True):
            if (
                supplied is None
                or sha256_file(supplied) != self.context.metadata["config_hashes"][str(expected)]
            ):
                raise ValueError("Macro registry mismatch")
        # Index the immutable run once. National applicability remains the
        # resolver's responsibility, including for five-table previews.
        metrics = self.tables["metric_scores"]
        if self._indexed_metrics is not metrics:
            self._metric_index = metrics.groupby("geo_id", sort=False).indices
            self._indexed_metrics = metrics
        candidates = pd.concat([
            metrics.iloc[self._metric_index.get(key, [])] for key in (geo_id, NATIONAL_GEO_ID)
        ])
        return resolve_snapshot(
            self.path, geo_id, *registries, reporting_month=self.month,
            _tables={**self.tables, "metric_scores": candidates}, _lineage=self.lineage,
        )

    def market(self, geo_id, name):
        snap = self.snapshot(geo_id)
        # The snapshot lists missing metrics within available dimensions.
        # Also name the configured children of wholly absent dimensions.
        gaps = snap.freshness["unavailable"]
        absent = set(gaps.get("demand", [])) | set(gaps.get("supply", []))
        if absent:
            from visualization.regime_snapshot import load_metric_memberships

            members = load_metric_memberships(REGISTRIES[1], absent)
            for dimension, group in members.groupby("dimension"):
                gaps[dimension + " metrics"] = sorted(group.canonical_metric_key)
        dims = pd.concat(snap.drivers.values(), ignore_index=True)
        dims["date"] = self.context.cutoff
        metrics = pd.concat(snap.metric_drivers.values(), ignore_index=True)
        metrics = metrics.rename(
            columns={"weighted_metric_contribution": "weighted_contribution", "evidence_date": "metric_date"}
        )
        metrics["evaluation_date"] = self.context.cutoff
        rows = self.tables["regime_assignments"]
        return Market(
            self.context,
            geo_id,
            name,
            "current",
            snap.current,
            trajectory(rows[rows.geo_id.eq(geo_id) & rows.date.le(self.context.cutoff)]),
            dims,
            metrics,
            {},
            snap.freshness,
        )

    def catalog_market(self, geo_id, name):
        """Keep historical/evidence-only entries without relaxing snapshot reconciliation."""
        rows = self.tables["regime_assignments"]
        history = rows[rows.geo_id.eq(geo_id) & rows.date.le(self.context.cutoff)]
        if history.date.eq(self.context.cutoff).any():
            return self.market(geo_id, name)
        scores = self.tables["metric_scores"]
        has_evidence = bool((scores.geo_id.eq(geo_id) & scores.date.le(self.context.cutoff)).any())
        return Market(
            self.context, geo_id, name,
            "never_classified" if history.empty else "historical_only",
            None, trajectory(history), pd.DataFrame(columns=["axis", "dimension"]),
            scores.iloc[:0], {}, {"has_evidence": has_evidence},
        )
