"""Read-only, run-scoped presentation inputs. No scoring or catalog selection."""

from dataclasses import dataclass
from pathlib import Path
import re

import pandas as pd
from regime.artifacts import RegimeArtifactStore
from regime.serving_input import sha256_file


@dataclass(frozen=True)
class RunContext:
    run_id: str
    scale: str
    cutoff: pd.Timestamp
    manifest_sha256: str
    metadata: dict
    experiment_id: str


@dataclass(frozen=True)
class Market:
    context: RunContext
    geo_id: str
    name: str
    availability: str
    current: dict | None
    trajectory: pd.DataFrame
    dimensions: pd.DataFrame
    metrics: pd.DataFrame
    evidence: dict[str, pd.DataFrame]
    freshness: dict
    cohort: str | None = None


def trajectory(rows):
    history = rows.sort_values("date").copy()
    history["gap_before"] = history.date.dt.to_period("M").astype("int64").diff().gt(1)
    return history


COMMON = {
    "regime_assignments": "date regime_type major_regime minor_regime demand_strength_score supply_pressure_score regime_strength",
    "coordinates": "date x_supply y_demand max_axis_age_days",
    "axis_scores": "date axis axis_score",
    "dimension_scores": "date dimension dimension_score",
    "metric_scores": "date canonical_metric_key metric_score",
}


def read_run(path: Path, month: str, scale: str, schemas: dict, *, expected_manifest=None):
    """Verify canonical file bindings before opening any Parquet data."""
    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
        raise ValueError("Expected reporting month YYYY-MM")
    cutoff = pd.Timestamp(month + "-01") + pd.offsets.MonthEnd()
    store = RegimeArtifactStore(path.parent)
    rid = path.name
    manifest_path = store.manifest_path(rid)
    if path.is_symlink() or manifest_path.is_symlink():
        raise ValueError("Unexpected run symlink")
    digest = sha256_file(manifest_path)
    if expected_manifest is not None and digest != expected_manifest:
        raise ValueError("Manifest identity mismatch")
    manifest = store.read_manifest(rid)
    artifacts = manifest["artifacts"]
    if (
        manifest["status"] != "complete"
        or manifest["schema_version"] != 1
        or not schemas.keys() <= artifacts.keys()
    ):
        raise ValueError("Incomplete run or missing required artifacts")
    for key, item in artifacts.items():
        rel = item["relative_path"]
        if (
            not re.fullmatch(r"(validation/)?[a-zA-Z0-9_.-]+", key)
            or rel != key + ".parquet"
            or item["artifact_name"] != Path(key).name
            or (path / rel).is_symlink()
            or (path / rel).parent.is_symlink()
        ):
            raise ValueError(f"Invalid artifact binding: {key}")
    checked = store.verify_run(rid)
    if not checked.exists.all() or not checked.hash_matches.all():
        raise ValueError("Artifact integrity failure")
    context = RunContext(rid, scale, cutoff, digest, manifest["metadata"], manifest["experiment_id"])
    tables = {}
    for key, fields in schemas.items():
        # verify_run checked every file, including artifacts outside this projection.
        frame = store.read_dataframe(rid, key, verify_hash=False)
        item = artifacts[key]
        required = set(fields.split())
        if key not in {"coverage_by_cohort", "reporting_coverage_by_cohort"}:
            required.add("geo_id")
        if (
            list(frame.columns) != item["columns"]
            or len(frame) != item["row_count"]
            or not required.issubset(frame.columns)
        ):
            raise ValueError(f"Invalid schema: {key}")
        for col in required.intersection(
            {"date", "evaluation_date", "metric_date", "component_source_date", "invalid_from", "valid_from"}
        ):
            frame[col] = pd.to_datetime(frame[col], errors="raise")
            if col != "valid_from" and frame[col].isna().any():
                raise ValueError(f"Missing {key}.{col}")
        tables[key] = frame
    assignments = tables["regime_assignments"]
    if (
        not assignments.regime_type.eq(scale).all()
        or assignments.duplicated(["geo_id", "date"]).any()
        or assignments[COMMON["regime_assignments"].split()].isna().any().any()
    ):
        raise ValueError("Invalid regime assignments or model")
    if sha256_file(manifest_path) != digest:
        raise ValueError("Manifest changed during read")
    return context, tables
