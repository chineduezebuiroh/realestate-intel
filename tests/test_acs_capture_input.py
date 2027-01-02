"""Offline annual capture acceptance using the real replay, pin and publication code."""
import base64
import copy
import json
from pathlib import Path

import pytest
import requests

from jobs.monthly_refresh import acs_backfill as backfill, acs_capture_input as capture
from sources.census_acs.artifact import PRODUCTS, geography_plan
from test_acs_backfill import Harness, IDENTITY, PublicationError, auth, missing
from test_acs_provider_evidence import batch_archive, verify_batch_archive


class ArchiveAPI:
    repository = backfill.REPOSITORY

    def __init__(self, archive, review):
        self.data = archive.read_bytes()
        self.review = copy.deepcopy(review)
        report = review["verification"]
        digest = report["archive_sha256"]
        self.release = {"id": 17, "immutable": True, "draft": False,
            "tag_name": f"acs-provider-capture/{digest}", "assets": [{"id": 18,
            "name": "acs-provider-evidence.zip", "size": len(self.data), "state": "uploaded",
            "digest": "sha256:" + digest}]}
        self.run = {"id": report["run_id"], "run_attempt": 1, "head_sha": report["capture_commit"],
            "repository": {"full_name": self.repository}, "event": "workflow_dispatch",
            "head_branch": "main", "path": ".github/workflows/acs-provider-evidence.yml",
            "conclusion": "success"}
        self.job = {"id": 16, "run_id": self.run["id"], "run_attempt": 1,
            "head_sha": self.run["head_sha"], "conclusion": "success",
            "steps": [{"name": capture.STEP, "conclusion": "success",
                       "started_at": review["started_at"], "completed_at": review["completed_at"]}]}
        self.artifact = {"id": report["artifact_id"], "workflow_run": self.run,
                         "name": "acs-provider-evidence", "digest": "sha256:" + digest}
        self.calls = []

    def request(self, method, url):
        assert method == "GET"
        self.calls.append(url)
        if url.startswith("/contents/config/acs_backfill_reviews/provider-"):
            return {"content": base64.b64encode(self.adopted)}, {}
        if url.startswith("/contents/"):
            return {"content": base64.b64encode(json.dumps(self.review).encode())}, {}
        return {"/releases/17": self.release, "/actions/jobs/16": self.job,
                f"/actions/runs/{self.run['id']}/attempts/1": self.run,
                f"/actions/artifacts/{self.artifact['id']}": self.artifact}[url], {}

    def download_asset(self, asset_id, destination):
        assert asset_id == 18
        destination.write_bytes(self.data)


def forbidden(*args, **kwargs):
    pytest.fail("no live provider retrieval allowed")


def setup_capture(tmp_path, monkeypatch, source="census_acs1", year=2019):
    monkeypatch.setattr(requests.Session, "request", forbidden)
    monkeypatch.delenv("CENSUS_API_KEY", raising=False)
    archive, kwargs, files = batch_archive(tmp_path, monkeypatch, source=source, years=(year,))
    _, report = verify_batch_archive(archive, **kwargs)
    review = {"mode": capture.MODE, "verification": report, "release_id": 17,
              "asset_id": 18, "attempt": 1, "job_id": 16, "started_at": "2020-01-01T00:00:00Z",
              "completed_at": "2020-01-01T00:03:00Z", "freshness": {
                  "reviewed_at": "2021-01-01T00:00:00Z", "reviewer": "fixture",
                  "provider_release_id": f"{PRODUCTS[source]}:{year}", "basis": "fixture errata review",
                  "eligible": True, "corrections": "none_applicable"}}
    h = Harness(tmp_path)
    h.acquire = h.retrieve = forbidden
    geography, excluded = geography_plan()
    h.plan = backfill.make_plan(source_id=source, vintages=[year], batch_size=1,
        identity=IDENTITY, code_commit="a" * 40, inventory=[missing(year)],
        evidence=json.loads(files["provider-evidence.json"]), geography=geography, excluded=excluded,
        authority=h.plan["authority"], capture=review)
    api = ArchiveAPI(archive, review)
    api.adopted = files[f"{year}/provider-evidence.json"]
    return h, api


@pytest.mark.parametrize("source", list(PRODUCTS))
def test_exact_annual_capture_and_pin_recovery(tmp_path, monkeypatch, source):
    h, api = setup_capture(tmp_path, monkeypatch, source)
    review = h.plan["capture"]
    capture.verify_hosted(api, review)
    capture.current_review(api, h.plan, "tip")
    api.calls.clear()
    pointers = copy.deepcopy(h.api.catalog["accepted"])
    # A finalized release alone cannot establish a cataloged parent.
    h.api.fail_at = "finalize"
    with pytest.raises(PublicationError, match="fixture finalize"):
        h.execute(capture_api=api)
    assert not h.api.catalog["immutable_records"]
    package = h.api.asset_bytes[22]
    original = api.data
    api.data = b""
    with pytest.raises(ValueError, match="size"):
        h.execute(capture_api=api)
    assert not h.results
    api.data = original
    result = h.execute(capture_api=api)[0]
    assert h.api.asset_bytes[22] == package
    member = result["pin"]["members"]["snapshot"]
    assert member["sha256"] == review["verification"]["entries"][0]["snapshot_sha256"]
    assert member["retrieved_at"] == review["completed_at"]
    origin = member["evidence"]["capture_origin"]
    assert origin["started_at"] == review["started_at"]
    assert origin["materialized_at"] == result["candidate"]["manifest"]["artifact_created_at"]
    assert result["result"]["accepted_pointer_changed"] is False
    assert h.api.catalog["accepted"] == pointers
    assert len(h.api.catalog["immutable_records"]) == len(h.results) == 1
    monkeypatch.setattr(backfill, "GitHubPinStore", lambda api, tip: h.pins)
    assert backfill.verify_capture_authority(api, h.plan, "tip")
    assert all(not call.startswith("/actions/") for call in api.calls)
    assert set(call for call in api.calls if not call.startswith("/contents/")) == {"/releases/17"}  # Actions retention is irrelevant after authorization.


def test_live_authorization_cannot_execute_capture(tmp_path, monkeypatch):
    h, api = setup_capture(tmp_path, monkeypatch)
    old = auth(h.plan)
    old["action"] = "acquire_physical_only"
    del old["authorization_id"]
    old = backfill._identified(backfill.AUTH_VERSION, old, "authorization_id")
    with pytest.raises(ValueError, match="authorization"):
        h.execute(capture_api=api, authorization=old)
    assert not api.calls and not h.api.writes


@pytest.mark.parametrize("mutation", ["digest", "mutable", "attempt", "manifest", "raw", "partial",
                                     "release", "correction", "ineligible", "mode", "wrong_asset"])
def test_reject_before_pin(tmp_path, monkeypatch, mutation):
    h, api = setup_capture(tmp_path, monkeypatch)
    review = h.plan["capture"]
    if mutation == "digest": api.release["assets"][0]["digest"] = "sha256:" + "0" * 64
    if mutation == "mutable": api.release["immutable"] = False
    if mutation == "attempt": review["attempt"] = 2
    if mutation == "manifest": review["verification"]["entries"][0]["response_manifest_sha256"] = "0" * 64
    if mutation == "raw": api.data = b"x" + api.data[1:]
    if mutation == "partial": review["verification"]["capture_validated"] = False
    if mutation == "release": review["freshness"]["provider_release_id"] = "acs/acs5:2019"
    if mutation == "correction": review["freshness"]["corrections"] = "unresolved"
    if mutation == "ineligible": review["freshness"]["eligible"] = False
    if mutation == "mode": review["mode"] = "live"
    if mutation == "wrong_asset": api.release["assets"][0]["id"] += 1
    del h.plan["plan_id"]
    h.plan = backfill._identified(backfill.PLAN_VERSION, h.plan, "plan_id")
    with pytest.raises(ValueError):
        h.execute(capture_api=api)
    assert not h.api.writes and not list((tmp_path / "pins").rglob("*.json"))


def test_review_revocation_and_hosted_provenance(tmp_path, monkeypatch):
    h, api = setup_capture(tmp_path, monkeypatch)
    capture.verify_adoption(api, h.plan, "tip")
    api.adopted += b" "
    with pytest.raises(ValueError, match="adopted"):
        capture.verify_adoption(api, h.plan, "tip")
    api.review["freshness"]["eligible"] = False
    with pytest.raises(ValueError, match="changed"):
        capture.current_review(api, h.plan, "tip")
    for obj, field in [(api.run, "head_branch"), (api.job["steps"][0], "completed_at"),
                       (api.artifact, "digest"), (api.job, "run_attempt")]:
        original = obj[field]
        obj[field] = "altered"
        with pytest.raises(ValueError, match="provenance"):
            capture.verify_hosted(api, h.plan["capture"])
        obj[field] = original


@pytest.mark.parametrize("member", ["000", "001", "002", "224"])
def test_missing_response_never_an_omission(tmp_path, monkeypatch, member):
    archive, kwargs, _ = batch_archive(tmp_path, monkeypatch, years=(2019,),
        mutate=lambda files: files.pop(f"2019/responses/{member}.body"))
    with pytest.raises(ValueError, match="allowlist"):
        verify_batch_archive(archive, **kwargs)


def test_read_only_preflight_and_separate_authorization(tmp_path, monkeypatch):
    import subprocess
    import sys
    from core.source_artifacts.catalog import empty_catalog

    h, api = setup_capture(tmp_path, monkeypatch)
    tip = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    review_path = Path(capture.review_path("census_acs1", 2019))
    evidence_path = tmp_path / "provider.json"
    evidence_path.write_bytes(api.adopted)
    plan_path, authorization_path = tmp_path / "plan.json", tmp_path / "auth.json"
    read_json = backfill.read_json

    def fixture_json(path):
        if path == review_path:
            return h.plan["capture"]
        if path.name == "acs_historical_governance.json":
            return {"current_scope": {}}
        return read_json(path)

    def read_only_api(repository, token, read_only):
        assert read_only and repository == api.repository
        return api

    monkeypatch.setattr(backfill, "read_json", fixture_json)
    monkeypatch.setattr(backfill, "GitHubAPI", read_only_api)
    monkeypatch.setattr(backfill, "repository_identity", lambda root: IDENTITY)
    monkeypatch.setattr(backfill, "_main_snapshot", lambda api: tip)
    monkeypatch.setattr(backfill, "_authority_files", lambda *args: None)
    monkeypatch.setattr(backfill, "_code_authority", lambda *args: None)
    monkeypatch.setattr(backfill.GitHubCatalogCAS, "read", lambda self: (empty_catalog(), None))
    monkeypatch.setattr(backfill, "GitHubPinStore", lambda api, tip: h.pins)
    args = ["acs_backfill", "--workspace", str(tmp_path)]
    monkeypatch.setattr(sys, "argv", args + ["--source-id", "census_acs1", "--vintages", "2019",
        "--capture-review", str(review_path), "--evidence", str(evidence_path), "--output", str(plan_path)])
    assert backfill.main() == 0
    plan = read_json(plan_path)
    assert plan["capture"] == h.plan["capture"]
    monkeypatch.setattr(sys, "argv", args + ["--action", "authorize", "--plan", str(plan_path),
        "--reviewed-plan-id", plan["plan_id"], "--actor", "reviewer", "--output", str(authorization_path)])
    assert backfill.main() == 0
    authorization = read_json(authorization_path)
    assert authorization["action"] == "acquire_verified_provider_capture"
    assert authorization["plan_id"] == plan["plan_id"]
    assert api.calls.count("/releases/17") == 2
    assert api.calls.count("/actions/jobs/16") == 2
    assert not h.api.writes


def test_prior_approval_cannot_follow_review_edits(tmp_path, monkeypatch):
    h, api = setup_capture(tmp_path, monkeypatch)
    previous = auth(h.plan)
    h.plan["capture"]["freshness"]["basis"] = "updated review"
    del h.plan["plan_id"]
    h.plan = backfill._identified(backfill.PLAN_VERSION, h.plan, "plan_id")
    with pytest.raises(ValueError, match="exact plan-bound authorization"):
        h.execute(capture_api=api, authorization=previous)
    assert not api.calls and not h.api.writes


def test_wrong_origin_in_rehashed_pin_stops_recovery(tmp_path, monkeypatch):
    from jobs.monthly_refresh.source_inputs import provider_pin
    h, api = setup_capture(tmp_path, monkeypatch)
    pin = h.execute(capture_api=api)[0]["pin"]
    members = copy.deepcopy(pin["members"])
    members["snapshot"]["evidence"]["capture_origin"]["archive_sha256"] = "0" * 64
    altered = provider_pin(cycle_id=pin["cycle_id"], source_id=pin["source_id"],
                           provider_release_id=pin["provider_release_id"], members=members)
    monkeypatch.setattr(h.pins, "get", lambda *args: altered)
    writes = list(h.api.writes)
    with pytest.raises(ValueError, match="durable pin differs"):
        h.execute(capture_api=api)
    assert h.api.writes == writes


def capture_fence(h, api, monkeypatch):
    monkeypatch.setattr(backfill, "repository_identity", lambda root: IDENTITY)
    monkeypatch.setattr(backfill, "_main_snapshot", lambda api: "a" * 40)
    monkeypatch.setattr(backfill, "_authority_files", lambda *args: None)
    monkeypatch.setattr(backfill, "_code_authority", lambda *args: None)
    fence = backfill.PlanAuthority(api=api, plan=h.plan, root=h.root)
    fence.current_commit(api.repository)
    return fence


def change_approval(api, change):
    if change == "revoke":
        api.review["freshness"]["eligible"] = False
    else:
        api.review["freshness"]["basis"] = "materially different correction review"


@pytest.mark.parametrize("change", ["revoke", "replace"])
def test_result_only_recovery_without_capture(tmp_path, monkeypatch, change):
    from core.source_artifacts.github_release import GitHubReleaseArtifactResolver
    from test_acs_backfill import FencedContentsAPI

    h, api = setup_capture(tmp_path, monkeypatch)
    h.result_failure = True
    with pytest.raises(PublicationError, match="fixture result"):
        h.execute(capture_api=api)
    writes = list(h.api.writes)
    api.calls.clear()
    api.download_asset = forbidden
    resolver = GitHubReleaseArtifactResolver(h.api.catalog, h.api, tmp_path / "recover")
    inventory = backfill.reconcile(catalog=h.api.catalog, source_id=h.plan["source_id"],
                                   vintages=[2019], resolve=resolver.resolve)
    assert inventory[0]["classification"] == "verified_existing_parent"

    def resolve(uri):
        return resolver.resolve(uri), h.api.catalog

    monkeypatch.setattr(backfill, "GitHubPinStore", lambda api, tip: h.pins)
    assert backfill.verify_capture_authority(api, h.plan, "tip", inventory=inventory,
                                             existing_publication=resolve)
    args = dict(capture_api=api, current_inventory=lambda: inventory, existing_publication=resolve,
                publish=forbidden)
    altered = copy.deepcopy(inventory)
    altered[0]["parents"][0]["package_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="contradicts"):
        h.execute(**{**args, "current_inventory": lambda: altered})
    with pytest.raises(ValueError, match="contradicts"):
        backfill.verify_capture_authority(api, h.plan, "tip", inventory=altered,
                                          existing_publication=resolve)
    assert not h.results

    # Change the approval after exact package resolution, just before result persistence.
    fence = capture_fence(h, api, monkeypatch)
    store_api = FencedContentsAPI()
    results = backfill.FencedResultStore(store_api, fence)
    original = copy.deepcopy(api.review)

    def interrupted_record(result, catalog):
        from jobs.monthly_refresh.cycle_results import governed_record
        policy = backfill.read_json(Path("config/monthly_refresh_policy.json"))
        change_approval(api, change)
        results.put(governed_record(result, policy, catalog))

    with pytest.raises(ValueError, match="capture review changed"):
        h.execute(**args, record=interrupted_record)
    assert not store_api.writes and not h.results
    api.review = original
    assert h.execute(**args)[0]["reused_verified_package"]
    assert len(h.results) == 1 and h.api.writes == writes
    assert "/releases/17" not in api.calls


@pytest.mark.parametrize("change", ["revoke", "replace"])
@pytest.mark.parametrize("boundary", ["pin", "draft", "upload", "finalize", "catalog", "result"])
def test_review_fenced_at_each_write(tmp_path, monkeypatch, change, boundary):
    from core.source_artifacts.github_release import GitHubCatalogCAS
    from test_acs_backfill import FencedContentsAPI

    h, api = setup_capture(tmp_path, monkeypatch)
    fence = capture_fence(h, api, monkeypatch)
    contents = FencedContentsAPI()
    if boundary in ("draft", "upload", "finalize"):
        count = ("draft", "upload", "finalize").index(boundary)
        original = h.api.request

        def request(method, url, **kwargs):
            value = original(method, url, **kwargs)
            if len(h.api.writes) == count:
                change_approval(api, change)
            return value

        monkeypatch.setattr(h.api, "request", request)

        def publish(path, source):
            fence.current_commit(api.repository)
            return backfill.exact_publish(artifact=path, source_id=source,
                api=backfill.FencedReleaseAPI(h.api, fence),
                cas=GitHubCatalogCAS(h.api, backfill.CATALOG_PATH, "main"),
                workspace=tmp_path / "publication", git_sha=h.plan["code_commit"])

        with pytest.raises(ValueError, match="capture review changed"):
            h.execute(capture_api=api, publish=publish)
        assert len(h.api.writes) == count and not h.results
        return

    receipts = []
    from core.source_artifacts.github_release import GitHubReleaseArtifactPublisher
    finalize = GitHubReleaseArtifactPublisher.finalize

    def save_receipt(self, uri):
        receipts.append(finalize(self, uri))
        return receipts[-1]

    monkeypatch.setattr(GitHubReleaseArtifactPublisher, "finalize", save_receipt)
    published = h.execute(capture_api=api)[0]
    if boundary == "pin":
        store = backfill.FencedPinStore(contents, fence)
        args = (published["pin"],)
    elif boundary == "catalog":
        from core.source_artifacts.catalog import empty_catalog
        contents.objects[backfill.CATALOG_PATH] = empty_catalog()
        store = backfill.FencedPhysicalCatalog(GitHubCatalogCAS(contents, backfill.CATALOG_PATH, "main"), fence)
        args = (published["publication"]["record"], receipts[0])
    else:
        store = backfill.FencedResultStore(contents, fence)
        args = (h.results[0],)
    change_approval(api, change)
    with pytest.raises(ValueError, match="capture review changed"):
        (store.add if boundary == "catalog" else store.put)(*args)
    assert not contents.writes
