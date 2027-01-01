"""Hosted common-lifecycle runner for one independently pinned ACS product."""
from __future__ import annotations

import argparse
import json
import os
import shutil
from pathlib import Path
from typing import Any, Callable, Mapping

from core.source_artifacts.github_release import GitHubAPI, GitHubCatalogCAS
from core.source_artifacts.hashing import write_canonical_json
from jobs.monthly_refresh.acs_monthly import (candidate, discover_pin, retrieve_pinned_snapshot)
from jobs.monthly_refresh.bps_hosted import CATALOG_PATH, publish_candidate
from jobs.monthly_refresh.cycle_results import GitHubCycleResultStore, governed_record
from jobs.monthly_refresh.source_inputs import GitHubPinStore, discover_persist_execute
from sources.census_acs.artifact import PRODUCTS


def publication_result(*, item: Mapping[str, Any], source_id: str, cycle_id: str) -> dict[str, Any]:
    """Common successful physical ACS result, including historical recovery."""
    return {"schema_version": "monthly_source_execution_result_v1", "source_id": source_id,
        "cycle_id": cycle_id, "status": "succeeded", "candidate_artifact_id": item["object_id"],
        "artifact_content_hash": item["artifact_content_hash"], "package_sha256": item["package_sha256"],
        "publication_state": "published_verified", "validation_status": "passed",
        "provider_release_id": item["metadata"]["provider_release_id"],
        "observation_max": item["metadata"]["observation_max"], "prior_artifact_id": None,
        "source_change_detected": True, "retryability": "not_applicable",
        "accepted_pointer_changed": False, "evidence_uri": item["logical_artifact_uri"]}


def execute_product(*, source_id: str, mode: str, cycle_id: str, workspace: Path,
                    pin_store: Any, discover: Callable[[], tuple[dict, dict[str, Path]]],
                    retrieve: Callable[[Mapping[str, Any], Path], Any],
                    build: Callable[..., dict], publish: Callable[[Path, str], Mapping[str, Any]],
                    record: Callable[[Mapping[str, Any], Mapping[str, Any]], Any]) -> dict[str, Any]:
    cached: dict[str, Path] = {}
    def discovery() -> dict:
        pin, paths = discover(); cached.update(paths); return pin
    def execution(pin: Mapping[str, Any]) -> dict[str, Any]:
        paths = cached
        if not paths:
            path = workspace / "pinned-input" / "snapshot"
            path.parent.mkdir(parents=True, exist_ok=True); retrieve(pin, path); paths = {"snapshot": path}
        artifact = workspace / "artifact"
        if artifact.exists(): shutil.rmtree(artifact)
        built = build(pin=pin, paths=paths, output=artifact, cycle_id=cycle_id)
        publication = dict(publish(artifact, source_id)); item = publication["record"]
        result = publication_result(item=item, source_id=source_id, cycle_id=cycle_id)
        record(result, publication["catalog"])
        return {"result": result, "pin": dict(pin), "candidate": built, "publication": publication}
    return discover_persist_execute(mode=mode, store=pin_store, cycle_id=cycle_id,
        source_id=source_id, required_members={"snapshot"}, discover_and_retrieve=discovery, execute=execution)


def reuse_governed(args, api, results, policy):
    """A monthly check can only reference an already governed acquisition."""
    from core.source_artifacts.github_release import GitHubReleaseArtifactResolver
    from core.source_artifacts.validation import validate_artifact
    from jobs.monthly_refresh.acs_family_resolution import _identity
    from jobs.monthly_refresh.acs_history import verify_inventory
    from jobs.monthly_refresh.acs_monthly import discover_vintages
    from jobs.monthly_refresh.acs_scope import ACSGovernance
    from jobs.monthly_refresh.source_inputs import provider_pin, validate_pin

    if args.branch != "main":
        raise ValueError("ACS monthly reuse requires main")
    source = args.source_id
    governance = ACSGovernance.load_production(api.repository, api.token)
    state = governance.current_state(source)
    if not state:
        raise ValueError("missing ACS historical state")
    verify_inventory(state["inventory"], governance, Path("."))
    member = state["inventory"]["parents"][-1]
    commit = governance.production_snapshot()["commit"]
    catalog, _ = GitHubCatalogCAS(api, CATALOG_PATH, commit).read()
    matches = [r for r in catalog["immutable_records"] if r["object_id"] == member["artifact_id"]]
    if len(matches) != 1 or any(member[k] != v for k, v in _identity(matches[0], source).items()):
        raise ValueError("ACS acquisition catalog binding mismatch")
    item = matches[0]
    resolver = GitHubReleaseArtifactResolver(catalog, api, args.workspace)
    path = resolver.resolve(item["logical_artifact_uri"])
    manifest = validate_artifact(path, expected_source_id=source)["manifest"]
    lineage = manifest.get("raw_source_lineage") or {}
    if not lineage.get("cycle_id") or not lineage.get("provider_pin"):
        raise ValueError("ACS acquisition lacks original normalized input evidence")
    original = validate_pin(lineage["provider_pin"], source_id=source, cycle_id=lineage["cycle_id"],
                            required_members={"snapshot"})
    release = f"{PRODUCTS[source]}:{member['vintage']}"
    if (original["provider_release_id"] != release or item["metadata"]["provider_release_id"] != release
            or manifest["provider_release_id"] != release or manifest["artifact_id"] != member["artifact_id"]
            or manifest["data_sha256"] != member["data_sha256"]
            or manifest["artifact_content_hash"] != member["artifact_content_hash"]):
        raise ValueError("ACS acquisition release or package mismatch")
    accepted = catalog["accepted"]["source"]["acs"]
    logical = resolver.resolve(f"artifact://source/acs/{accepted}")
    previous = validate_artifact(logical, expected_source_id="acs")["manifest"]
    if previous["artifact_id"] != accepted:
        raise ValueError("accepted logical ACS identity mismatch")
    prior = previous["acs_historical_family"]["historical_states"][source]["inventory"]["parents"][-1]
    # Preserve the original snapshot commitment and retrieval time. Never label
    # a new cycle check as a fresh observation retrieval.
    snapshot = {**original["members"]["snapshot"], "governed_reuse": {
        "state_id": state["state_id"], "acquisition": member, "original_pin_id": original["pin_id"]}}
    expected = provider_pin(cycle_id=args.cycle_id, source_id=source, provider_release_id=release,
                            members={"snapshot": snapshot})

    def discover():
        if max(discover_vintages(source)) != member["vintage"]:
            raise ValueError("ACS release differs from installed vintage; annual review required")
        governance.current_commit(api.repository)
        return expected

    def execute(pin):
        if pin != expected:
            raise ValueError("ACS reuse pin no longer matches current inventory")
        governance.current_commit(api.repository)
        result = publication_result(item=item, source_id=source, cycle_id=args.cycle_id)
        result.update(source_change_detected=prior != member, prior_artifact_id=prior["artifact_id"])
        if args.mode != "replay":
            results.put(governed_record(result, policy, catalog))
        return result

    return discover_persist_execute(mode=args.mode, store=GitHubPinStore(api, args.branch),
        cycle_id=args.cycle_id, source_id=source, required_members={"snapshot"},
        discover_and_retrieve=discover, execute=execute)


def main() -> int:
    parser = argparse.ArgumentParser(); parser.add_argument("--source-id", choices=sorted(PRODUCTS), required=True)
    parser.add_argument("--governed-reuse", action="store_true")
    parser.add_argument("--mode", choices=("normal", "resume", "replay"), required=True)
    parser.add_argument("--cycle-id", required=True); parser.add_argument("--repository", required=True)
    parser.add_argument("--branch", required=True); parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True); args = parser.parse_args()
    api = GitHubAPI(args.repository, os.environ.get("GITHUB_TOKEN", "")); cas = GitHubCatalogCAS(api, CATALOG_PATH, args.branch)
    policy = json.loads(Path("config/monthly_refresh_policy.json").read_text())
    results = GitHubCycleResultStore(api, args.branch)
    if args.governed_reuse:
        result = reuse_governed(args, api, results, policy)
        write_canonical_json(args.output, result)
        print(json.dumps(result, sort_keys=True))
        return 0

    def publish(path: Path, source: str) -> Mapping[str, Any]:
        return publish_candidate(artifact=path, source_id=source, api=api, cas=cas,
            workspace=args.workspace / "publication", git_sha=os.environ.get("GITHUB_SHA", "unknown"),
            logical_source_id=source)
    value = execute_product(source_id=args.source_id, mode=args.mode, cycle_id=args.cycle_id,
        workspace=args.workspace, pin_store=GitHubPinStore(api, args.branch),
        discover=lambda: discover_pin(cycle_id=args.cycle_id, source_id=args.source_id,
                                      workspace=args.workspace / "discovery"),
        retrieve=lambda pin, path: retrieve_pinned_snapshot(pin, path), build=candidate, publish=publish,
        record=lambda result, catalog: results.put(governed_record(result, policy, catalog)))
    write_canonical_json(args.output, value["result"]); print(json.dumps(value["result"], sort_keys=True)); return 0


if __name__ == "__main__": raise SystemExit(main())
