"""Separately authorized initial release registration and first activation."""
import argparse
import hashlib
import json
import os
import subprocess
import tarfile
from pathlib import Path

from core.source_artifacts.github_release import (
    GitHubAPI, GitHubCatalogCAS, GitHubReleaseArtifactPublisher, GitHubReleaseArtifactResolver,
)
from core.source_artifacts.hashing import sha256_file, sha256_json
from core.source_artifacts.object_package import publish_object
from core.source_artifacts.package import extract_publication_package
from core.source_artifacts.validation import validate_artifact
from jobs.monthly_refresh.local import INITIAL_ID, INITIAL_SHA, KIND, record
from scripts.accept_local_acs5_aggregate_offline import accept


def register(cas, package, kind, oid, digest, metadata, members, git_sha):
    catalog, _ = cas.read()
    if catalog["accepted"].get(KIND) is not None:
        raise ValueError("stale initial Local pointer")
    if any(r["object_id"] == oid and r["object_type"] == kind for r in catalog["immutable_records"]):
        current = record(catalog, kind, oid)
        if current["package_sha256"] != sha256_file(package) or current["artifact_content_hash"] != digest:
            raise ValueError("registered package conflict")
        return
    source = kind == "source"
    uri = ("artifact://source/census_acs5/" if source else f"artifact://{KIND}/") + oid
    tag = ("source-artifact/census_acs5/" if source else "local-acs5-supplement/") + oid
    updated, receipt, _ = publish_object(
        publisher=GitHubReleaseArtifactPublisher(cas.api), catalog=catalog, package=package,
        logical_uri=uri, object_id=oid, object_type=kind, artifact_content_hash=digest,
        object_metadata=metadata, member_hashes=members, remote_repository=cas.api.repository,
        release_tag=tag, release_id=1, asset_id=1, asset_filename=oid + ".tar",
        publisher_git_sha=git_sha, published_at="pending", contract_versions=["local_acs5_supplement_v1"])
    if receipt["package_sha256"] != sha256_file(package):
        raise ValueError("publication hash mismatch")
    cas.add(record(updated, kind, oid), receipt)


def publish(cas, stage, stage_id, workspace):
    # Rebuild and reconcile all dependencies before the first remote write.
    report = accept(stage_dir=stage, expected_stage_id=stage_id, output=workspace / "offline")
    if (report["aggregate_id"], report["aggregate_package_sha256"]) != (INITIAL_ID, INITIAL_SHA):
        raise ValueError("unaccepted initial aggregate")
    package = workspace / "offline" / "aggregate.tar"
    with tarfile.open(package, "r:") as archive:
        members = {m.name: hashlib.sha256(archive.extractfile(m).read()).hexdigest()
                   for m in archive.getmembers()}
        aggregate = json.load(archive.extractfile("local-acs5-supplement.json"))
    git_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    for item in aggregate["artifacts"]:
        path = stage / f"acs5-{item['vintage']}.tar"
        directory = extract_publication_package(path, workspace / str(item["vintage"]),
                                                expected_sha256=item["package_sha256"])
        manifest = validate_artifact(directory, expected_source_id="census_acs5")["manifest"]
        metadata = {"source_id": "census_acs5", "data_sha256": item["data_sha256"],
                    "provider_release_id": manifest["provider_release_id"],
                    "observation_max": manifest["observation_max"]}
        register(cas, path, "source", item["artifact_id"], item["artifact_content_hash"],
                 metadata, {}, git_sha)
    register(cas, package, KIND, INITIAL_ID, sha256_json(aggregate),
             {"inventory_id": aggregate["inventory_id"], "member_hashes": members}, members, git_sha)


def handoff(cas, action, authorization, workspace, stage=None, stage_id=None, expected_old=None):
    if action not in ("publish", "activate"):
        raise ValueError("unknown initial action")
    if action == "publish" and (not stage or not stage_id):
        raise ValueError("exact stage required")
    if action == "activate" and expected_old != "absent":
        raise ValueError("explicit absent expectation required")
    target = stage_id if action == "publish" else "absent"
    if authorization != f"{action.upper()}/{cas.api.repository}/{cas.branch}/{INITIAL_ID}/{INITIAL_SHA}/{target}":
        raise ValueError("exact initial authorization required")
    before, _ = cas.read()
    if before["accepted"].get(KIND) is not None:
        raise ValueError("stale initial Local pointer")
    workspace.mkdir(parents=True, exist_ok=False)
    if action == "publish":
        publish(cas, stage, stage_id, workspace)
    catalog, _ = cas.read()
    entry = record(catalog, KIND, INITIAL_ID)
    if entry["package_sha256"] != INITIAL_SHA or catalog["accepted"] != before["accepted"]:
        raise ValueError("registration or pointer conflict")
    resolver = GitHubReleaseArtifactResolver(catalog, cas.api, workspace / "verify")
    directory = resolver.resolve(entry["logical_artifact_uri"])
    aggregate = json.loads((directory / "local-acs5-supplement.json").read_text())
    if aggregate["aggregate_id"] != INITIAL_ID:
        raise ValueError("initial identity mismatch")
    if action == "activate":
        cas.activate_local_acs5(aggregate, expected_old=None, workspace=workspace / "activation")
        durable, _ = cas.read()
        if durable["accepted"] != {**before["accepted"], KIND: INITIAL_ID}:
            raise ValueError("activation reread mismatch")
    else:
        from core.source_artifacts.local_acs5_supplement import activate_verified
        # Dry verification only. Discard the pure transition.
        activate_verified(catalog, aggregate, expected_old=None, resolver=resolver)
    return {"action": action, "verified": INITIAL_ID, "package_sha256": INITIAL_SHA}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["publish", "activate"])
    for name in ("repository", "branch", "authorization"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--stage", type=Path)
    parser.add_argument("--stage-id")
    parser.add_argument("--expected-old", choices=["absent"])
    args = vars(parser.parse_args())
    api = GitHubAPI(args.pop("repository"), os.environ["GITHUB_TOKEN"])
    cas = GitHubCatalogCAS(api, "config/artifact_catalog.json", args.pop("branch"))
    print(json.dumps(handoff(cas, **args)))


if __name__ == "__main__":
    main()
