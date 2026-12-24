"""August R3 only. Rehearse the Local monthly stage with a disposable fixture catalog."""
import argparse
import json
import subprocess
from pathlib import Path

import duckdb

from core.source_artifacts.catalog import activate_object, record_key, validate_catalog
from core.source_artifacts.fixture_remote import CatalogPackageResolver, OfflineArtifactPublisher
from core.source_artifacts.hashing import sha256_file, sha256_json
from core.source_artifacts.object_package import build_object_package, publish_object
from core.source_artifacts.serving_market import create_serving_manifest, promote_serving
from jobs.monthly_refresh import local
from regime.local_production import APPROVED_CONFIG_ID, MODEL
from scripts.accept_local_acs5_aggregate_offline import build_fixture
from scripts.reconcile_local_production import KEYS, check_run
from scripts.validate_governed_local_acs5 import LP1_MANIFEST, R3_SHA, equal

CATALOG = Path("config/artifact_catalog.json")
CANONICAL = "market__2026-08__r3__ad3ee357861fa93e"
LEGACY = "serving__" + CANONICAL + "__ec64d03c751e1117"
CYCLE = "monthly_cycle__2026-08__a9e022a980d29cd7"
MONTH = "2026-08"
CONTROL = "local_production_august_2026_r3_v1"


def snapshot(roots):
    hashes = {}
    for root in roots:
        for path in [root, *root.rglob("*")]:
            if path.is_symlink():
                raise ValueError(f"symlink in frozen input {path}")
            if path.is_file():
                hashes[str(path)] = sha256_file(path)
    return hashes


def serving_fixture(catalog, packages, receipts, db, output, commit):
    # Copy only the two historical lineage records. Never import live pointers.
    history = validate_catalog(json.loads(CATALOG.read_text()))
    legacy = local.record(history, "serving_market", LEGACY)["metadata"]
    if legacy["database_sha256"] != R3_SHA or legacy["canonical_market_artifact_id"] != CANONICAL:
        raise ValueError("legacy R3 identity mismatch")
    market = local.record(history, "canonical_market", CANONICAL)
    sources = local.record(history, "source_set", market["metadata"]["source_set_id"])
    for item in (sources, market):
        catalog["immutable_records"].append(item)
        catalog["immutable_records"].sort(key=record_key)
        catalog = activate_object(catalog, item["object_type"], item["object_id"])
    month = local.cycle_month(catalog, CYCLE, CANONICAL)
    with duckdb.connect(str(db), read_only=True) as connection:
        rows = connection.execute("select count(*) from fact_timeseries").fetchone()[0]
    path = output / "serving-market.json"
    manifest = create_serving_manifest(
        path, database_path=db, canonical_market_artifact_id=CANONICAL,
        canonical_database_sha256=market["metadata"]["database_sha256"],
        validation={"status": "passed", "row_count": rows, "cycle_id": CYCLE,
                    "reporting_month": month, "offline_fixture_only": True, "legacy_id": LEGACY},
        built_at="offline-fixture", builder_git_sha=commit)
    sid = manifest["serving_artifact_id"]
    if sid == LEGACY or manifest["database_sha256"] != R3_SHA:
        raise ValueError("invalid offline envelope")
    package = output / "fixture-serving.tar"
    packed = build_object_package({path.name: path, "market_serving.duckdb": db}, package)
    asset = max(packages) + 1
    catalog, receipt, _ = publish_object(
        publisher=OfflineArtifactPublisher(), catalog=catalog, package=package,
        logical_uri="artifact://serving_market/" + sid, object_id=sid, object_type="serving_market",
        artifact_content_hash=sha256_json(manifest), member_hashes=packed["member_hashes"],
        object_metadata={"canonical_market_artifact_id": CANONICAL, "database_sha256": R3_SHA},
        remote_repository="fixture/local", release_tag="serving-market/offline",
        release_id=asset, asset_id=asset, asset_filename=package.name, publisher_git_sha=commit,
        published_at="offline", contract_versions=["offline"])
    packages[asset] = package
    receipts[receipt["receipt_id"]] = receipt
    catalog, _ = promote_serving(catalog, expected_canonical=CANONICAL,
                                 expected_serving=None, serving_artifact_id=sid)
    return catalog, sid


def reconcile(candidate, control):
    actual, manifest = check_run(candidate)
    expected, reference = check_run(control)
    meta = manifest["metadata"]
    for key in ("configuration_identity", "serving_db_sha256", "inventory_id", "mapping_sha256",
                "acceptance_identity", "evidence_sha256", "reporting_month", "reporting_cutoff",
                "latest_engine_evaluation_date", "historical_score_semantics"):
        if meta[key] != reference["metadata"][key]:
            raise ValueError("L-P1 provenance mismatch " + key)
    tables = {**KEYS, "geography_status": ["geo_id"], "reporting_coverage_by_cohort": ["stage", "cohort"]}
    counts = {}
    for name, keys in tables.items():
        frame = actual.read_dataframe(candidate.name, name)
        equal(frame, expected.read_dataframe(control.name, name), keys, name)
        counts[name] = len(frame)
    return counts


def accept(*, stage_dir, db, production, output):
    if output.exists() or output.is_symlink():
        raise FileExistsError(output)
    roots = (stage_dir, db.parent, production, CATALOG)
    if any(output.resolve().is_relative_to(p.resolve()) for p in roots):
        raise ValueError("output overlaps frozen input")
    if not db.is_file() or not (stage_dir / "stage.json").is_file() or not (production / "manifest.json").is_file():
        raise FileNotFoundError("frozen R3 database, stage and L-P1 run required")
    before = snapshot(roots)
    if before[str(db)] != R3_SHA or before[str(production / "manifest.json")] != LP1_MANIFEST:
        raise ValueError("frozen database or L-P1 manifest mismatch")
    if production.name != CONTROL or check_run(production)[1]["run_id"] != CONTROL:
        raise ValueError("wrong L-P1 control")
    stage = json.loads((stage_dir / "stage.json").read_text())
    if stage["serving_db_sha256"] != R3_SHA or any(
            item["package_filename"] != f"acs5-{item['vintage']}.tar"
            or not isinstance(item["vintage"], int) for item in stage["artifacts"]):
        raise ValueError("invalid R3 stage")
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    output.mkdir(parents=True, exist_ok=False)
    report, catalog, packages, receipts = build_fixture(
        stage_dir=stage_dir, expected_stage_id=stage["stage_id"], output=output / "annual")
    if (report["aggregate_id"], report["aggregate_package_sha256"], report["source_count"],
            report["physical_rows"], report["receipt_count"]) != (local.INITIAL_ID, local.INITIAL_SHA, 14, 2897, 23):
        raise ValueError("unaccepted annual fixture")
    catalog, sid = serving_fixture(catalog, packages, receipts, db, output, commit)
    resolver = CatalogPackageResolver(catalog, packages, receipts, output / "transport")
    run = local.monthly(catalog=catalog, resolver=resolver, cycle=CYCLE, serving_id=sid, workspace=output)
    inputs = output / "inputs"
    binding = json.loads((inputs / "binding.json").read_text())
    resolution = json.loads((inputs / "resolution.json").read_text())
    body = {"schema_version": "local_acs5_cycle_resolution_v1", "target_month": MONTH,
            "aggregate_id": local.INITIAL_ID, "serving_artifact_id": sid, "binding_id": stage["binding_id"]}
    rid = sha256_json(body)
    run_id = "local_production_" + rid
    if resolution != {**body, "resolution_id": rid} or run["run_id"] != run_id:
        raise ValueError("monthly resolution mismatch")
    if (binding["binding_id"] != stage["binding_id"] or binding["serving_db_sha256"] != R3_SHA
            or binding["omission_count"] != 55 or binding["eligible_geographies"] != 139):
        raise ValueError("L-P2A binding mismatch")
    required = {"input_mode": "catalog", "cycle_resolution": resolution, "model_id": MODEL,
                "configuration_identity": APPROVED_CONFIG_ID, "reporting_month": MONTH,
                "serving_db_sha256": R3_SHA, "input_binding_id": stage["binding_id"],
                "input_binding_sha256": sha256_file(inputs / "binding.json"), "git_sha": commit}
    if any(run["metadata"][k] != v for k, v in required.items()):
        raise ValueError("monthly run provenance mismatch")
    candidate = output / "runs" / run_id
    counts = reconcile(candidate, production)
    if counts["regime_assignments"] != 13504 or snapshot(roots) != before:
        raise ValueError("assignment count or frozen input mismatch")
    receipt = dict(resolution, status="passed", catalog="in_memory_fixture_only",
                   production_activation=False, remote_publication=False, network_used=False,
                   legacy_serving_id=LEGACY, serving_db_sha256=R3_SHA, cycle_id=CYCLE,
                   aggregate_package_sha256=local.INITIAL_SHA, stage_id=stage["stage_id"],
                   physical_observations=report["physical_rows"], source_artifacts=report["source_count"],
                   acquisition_receipts=report["receipt_count"], configuration_identity=APPROVED_CONFIG_ID,
                   binding_sha256=required["input_binding_sha256"], frozen_inventory_sha256=sha256_json(before),
                   git_sha=commit, git_dirty=run["metadata"]["git_dirty"], run_id=run_id,
                   manifest_sha256=sha256_file(candidate / "manifest.json"), lp1_manifest_sha256=LP1_MANIFEST,
                   frozen_inputs_unchanged=True, analytical_tables_exact=len(KEYS), reporting_tables_exact=2,
                   assignments=counts["regime_assignments"], eligible_geographies=139, omissions=55)
    receipt["schema_version"] = "local_monthly_offline_acceptance_v1"
    with (output / "receipt.json").open("x") as stream:
        json.dump(receipt, stream, indent=2, sort_keys=True)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("stage-dir", "db", "production", "output"):
        parser.add_argument("--" + option, type=Path, required=True)
    print(json.dumps(accept(**vars(parser.parse_args())), indent=2, sort_keys=True))
