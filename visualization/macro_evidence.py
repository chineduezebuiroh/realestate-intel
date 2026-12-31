"""Read and reconcile persisted Macro driver evidence. Never assign a regime."""

import json
import math

import pandas as pd

from regime._04_asof_aligner import CAPITAL_MARKET_METRICS, NATIONAL_GEO_ID
from regime.serving_input import sha256_file


def read_lineage(path, cutoff, *, verified_manifest=None):
    """Project one evaluation date. The adapter has verified every manifest binding."""
    manifest = path / "manifest.json"
    if verified_manifest and sha256_file(manifest) != verified_manifest:
        raise ValueError("Macro manifest changed during read")
    artifacts = json.loads(manifest.read_text())["artifacts"] if manifest.exists() else {}
    result = {}
    for name in ("aligned_metric_scores", "metric_contributions", "dimension_contributions"):
        source = path / (name + ".parquet")
        if name not in artifacts:
            if source.exists() and manifest.exists():
                raise ValueError(f"Unbound Macro lineage: {name}")
            if not source.exists():
                continue
        else:
            item = artifacts[name]
            if (source.is_symlink() or item["relative_path"] != source.name
                    or (not verified_manifest and sha256_file(source) != item["sha256"])):
                raise ValueError(f"Invalid Macro lineage binding: {name}")
        date = "date" if name == "dimension_contributions" else "evaluation_date"
        frame = pd.read_parquet(source, filters=[(date, "==", cutoff)])
        if "metric_date" in frame:
            frame["metric_date"] = pd.to_datetime(frame.metric_date)
        result[name] = frame
    return result


def check_number(actual, expected, context, tolerance=1e-12):
    if not math.isfinite(float(actual)) or not math.isclose(float(actual), float(expected), abs_tol=tolerance, rel_tol=0):
        raise ValueError(f"{context}: persisted {actual}, evidence {expected}")


def check_coverage(parent, child, rows, age, *, required=False):
    count, total, oldest = child + "_count", child + "_weight_sum", "max_" + child + "_age_days"
    if not required and count not in parent and total not in parent:
        # Legacy complete five-table previews can lack coverage metadata.
        if oldest in parent and parent[oldest] != age:
            raise ValueError(f"{child} age mismatch")
        return
    if not {count, total, oldest} <= set(parent.index):
        raise ValueError(f"Missing {child} coverage diagnostics")
    if parent[count] != len(rows) or parent[oldest] != age:
        raise ValueError(f"{child} coverage mismatch: count {parent[count]} vs {len(rows)}, age {parent[oldest]} vs {age}")
    check_number(parent[total], rows[child + "_weight"].sum(), total)


def aligned_evidence(metrics, wanted, geo_id, latest, aligned):
    """One-date equivalent of _04_asof_aligner, with explicit source identity."""
    own = metrics.geo_id.eq(geo_id)
    if not own.any():
        raise ValueError(f"No native Macro metric series for {geo_id}")
    eligible = own | (
        metrics.geo_id.eq(NATIONAL_GEO_ID) & metrics.canonical_metric_key.isin(CAPITAL_MARKET_METRICS)
    )
    candidates = metrics.loc[eligible & metrics.canonical_metric_key.isin(wanted)
                             & metrics.date.le(latest)].copy()
    key = "canonical_metric_key"
    if candidates.duplicated([key, "date"]).any():
        raise ValueError("Duplicate or ambiguous as-of metric source")
    # Production selects the last row first, then drops missing scores. No age expiry.
    raw = candidates.sort_values("date").drop_duplicates(key, keep="last").dropna(subset=["metric_score"])
    raw = raw.rename(columns={"date": "metric_date", "geo_id": "evidence_geo_id"}).copy()
    raw["metric_age_days"] = (latest - raw.metric_date).dt.days
    if aligned is None:
        return raw
    selected = aligned.loc[aligned[key].isin(wanted)].copy()
    if selected.duplicated(key).any() or set(selected[key]) != set(raw[key]):
        raise ValueError(f"Aligned metric membership mismatch: {sorted(set(selected[key]) ^ set(raw[key]))}")
    source = raw.set_index(key).loc[selected[key]].reset_index()
    selected = selected.reset_index(drop=True)
    for field in ("metric_score", "metric_date", "metric_age_days"):
        if not selected[field].eq(source[field]).all():
            raise ValueError(f"Aligned {field} disagrees with source observations")
    selected["evidence_geo_id"] = source.evidence_geo_id
    return selected


def use_lineage(groups, persisted, child, active_dimensions):
    """Verify both directions of the parent-child join before using persisted values."""
    if persisted is None:
        return
    metric = child == "metric"
    parent, key = ("dimension", "canonical_metric_key") if metric else ("axis", "dimension")
    if metric:
        persisted = persisted[persisted.dimension.isin(active_dimensions)]
    keys = [parent, key]
    expected = pd.concat(groups.values(), ignore_index=True)
    if metric:
        expected = expected[expected.metric_weight.gt(0)]
    left = expected.set_index(keys, verify_integrity=True).sort_index()
    right = persisted.set_index(keys, verify_integrity=True).sort_index()
    if not left.index.equals(right.index):
        raise ValueError(f"Inconsistent {child} contribution membership")
    if not right.parent_identifier.eq(right.index.get_level_values(parent)).all():
        raise ValueError(f"Inconsistent {child} parent")
    value = "weighted_metric_contribution" if metric else "weighted_contribution"
    fields = {child + "_score": "score", child + "_weight": "configured_weight",
              "effective_" + child + "_weight": "effective_weight", value: "weighted_contribution"}
    if metric:
        for field in ("metric_date", "metric_age_days"):
            if not left[field].eq(right[field]).all():
                raise ValueError(f"Inconsistent contribution {field}")
    for displayed, stored in fields.items():
        if not (left[displayed] - right[stored]).abs().le(1e-12).all():
            raise ValueError(f"Inconsistent {child} contribution {stored}")
    for name, rows in groups.items():
        bound = rows[child + "_weight"].gt(0)
        selected = right.loc[name].loc[rows.loc[bound, key]]
        for displayed, stored in fields.items():
            rows.loc[bound, displayed] = selected[stored].to_numpy()
