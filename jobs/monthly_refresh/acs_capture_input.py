"""Read-only input adapter for an explicitly reviewed annual ACS capture."""
from __future__ import annotations

import base64
import hashlib
import json
import re
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from core.source_artifacts.hashing import sha256_json
from jobs.monthly_refresh.acs_monthly import write_snapshot
from sources.census_acs.artifact import PRODUCTS

MODE = "verified_provider_capture"
VERIFIER = "scripts/verify_acs_provider_evidence_batch.py"
STEP = "Capture and validate exact provider evidence"


def utc(value):
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError("capture requires a UTC timestamp")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def review_path(source, year):
    return f"config/acs_backfill_reviews/capture-{source}-{year}.json"


def validate(review, source, years):
    if len(years) != 1 or not isinstance(review, dict) or set(review) != {
        "mode", "verification", "attempt", "job_id", "started_at", "completed_at",
        "release_id", "asset_id", "freshness"
    } or review["mode"] != MODE:
        raise ValueError("exact annual capture review required")
    report = review["verification"]
    ids = [review[k] for k in ("attempt", "job_id", "release_id", "asset_id")]
    ids.extend([report["run_id"], report["artifact_id"]])
    if (any(type(i) is not int or i <= 0 for i in ids)
            or report["source_id"] != source or report["vintages"] != years
            or report["captured_vintages"] != years or report["capture_validated"] is not True
            or report["failed_captures_not_adopted"] or report["validated"] is not True
            or not re.fullmatch("[a-f0-9]{64}", report["archive_sha256"])
            or not re.fullmatch("[a-f0-9]{40}", report["capture_commit"])):
        raise ValueError("invalid capture identity or incomplete inventory")
    approval = review["freshness"]
    if (set(approval) != {"provider_release_id", "corrections", "eligible", "reviewed_at",
                          "reviewer", "basis"}
            or approval["provider_release_id"] != f"{PRODUCTS[source]}:{years[0]}"
            or approval["eligible"] is not True or approval["corrections"] != "none_applicable"
            or not all(isinstance(approval[k], str) and approval[k].strip() for k in ("reviewer", "basis"))
            or not utc(review["started_at"]) <= utc(review["completed_at"]) <=
            utc(approval["reviewed_at"]) <= datetime.now(timezone.utc)):
        raise ValueError("capture lacks current reviewed release eligibility")


def current_review(api, plan, tip):
    """The reviewed main file is also the revocation point for pending writes."""
    path = review_path(plan["source_id"], plan["vintages"][0])
    remote, _ = api.request("GET", f"/contents/{path}?ref={tip}")
    if sha256_json(json.loads(base64.b64decode(remote["content"]))) != sha256_json(plan["capture"]):
        raise ValueError("capture review changed on main")


def provider_path(source, year):
    return f"config/acs_backfill_reviews/provider-{source.removeprefix('census_')}-{year}.json"


def verify_adoption(api, plan, tip):
    """Require the independently adopted single-year evidence, byte for byte."""
    year = plan["vintages"][0]
    path = provider_path(plan["source_id"], year)
    remote, _ = api.request("GET", f"/contents/{path}?ref={tip}")
    verify_adopted_bytes(plan, base64.b64decode(remote["content"]))


def verify_adopted_bytes(plan, body):
    year = plan["vintages"][0]
    report = plan["capture"]["verification"]
    expected = {str(year): plan["entries"][0]["provider_evidence"]}
    if (hashlib.sha256(body).hexdigest() != report["entries"][0]["evidence_sha256"]
            or sha256_json(json.loads(body)) != sha256_json(expected)):
        raise ValueError("capture differs from exact adopted evidence")


def verify_hosted(api, review):
    """Attest the capture step while Actions metadata is available, before authorization."""
    report = review["verification"]
    run_id, attempt = report["run_id"], review["attempt"]
    run, _ = api.request("GET", f"/actions/runs/{run_id}/attempts/{attempt}")
    job, _ = api.request("GET", f"/actions/jobs/{review['job_id']}")
    artifact, _ = api.request("GET", f"/actions/artifacts/{report['artifact_id']}")
    steps = [s for s in job["steps"] if s["name"] == STEP]
    if (run["repository"]["full_name"] != api.repository or run["id"] != run_id
            or run["run_attempt"] != attempt or run["head_sha"] != report["capture_commit"]
            or run["path"] != ".github/workflows/acs-provider-evidence.yml"
            or run["head_branch"] != "main" or run["event"] != "workflow_dispatch"
            or run["conclusion"] != "success" or job["run_id"] != run_id
            or job["id"] != review["job_id"] or job["run_attempt"] != attempt
            or job["head_sha"] != run["head_sha"] or job["conclusion"] != "success"
            or len(steps) != 1 or steps[0]["conclusion"] != "success"
            or steps[0]["started_at"] != review["started_at"]
            or steps[0]["completed_at"] != review["completed_at"]
            or artifact["id"] != report["artifact_id"] or artifact["name"] != "acs-provider-evidence"
            or artifact["workflow_run"]["id"] != run_id
            or artifact["workflow_run"]["head_sha"] != run["head_sha"]
            or artifact["digest"] != "sha256:" + report["archive_sha256"]):
        raise ValueError("hosted capture provenance mismatch")


def replay(api, plan):
    from scripts.verify_acs_provider_evidence_batch import verify_batch_archive

    review = plan["capture"]
    source, years = plan["source_id"], plan["vintages"]
    validate(review, source, years)
    report = review["verification"]
    digest = report["archive_sha256"]
    release, _ = api.request("GET", f"/releases/{review['release_id']}")
    assets = release["assets"]
    if (release["id"] != review["release_id"] or release["immutable"] is not True
            or release["draft"] is not False or release["tag_name"] != f"acs-provider-capture/{digest}"
            or len(assets) != 1 or assets[0]["id"] != review["asset_id"]
            or assets[0]["name"] != "acs-provider-evidence.zip" or assets[0]["state"] != "uploaded"
            or assets[0]["digest"] != "sha256:" + digest or not 0 < assets[0]["size"] <= 256 * 1024**2):
        raise ValueError("immutable capture release mismatch")
    with tempfile.TemporaryDirectory() as directory:
        archive = Path(directory) / "capture.zip"
        api.download_asset(review["asset_id"], archive)
        if archive.stat().st_size != assets[0]["size"]:
            raise ValueError("capture asset size mismatch")
        files, verified = verify_batch_archive(archive, expected_sha256=digest, source_id=source,
            vintages=years, run_id=report["run_id"], artifact_id=report["artifact_id"],
            capture_commit=report["capture_commit"])
        with zipfile.ZipFile(archive) as z:
            hosted = json.loads(z.read("batch-summary.json"))["hosted_run"]
        if (hosted["GITHUB_RUN_ATTEMPT"] != str(review["attempt"])
                or sha256_json(verified) != sha256_json(report)):
            raise ValueError("capture verification report mismatch")
    year = years[0]
    evidence = json.loads(files[f"provider-{source.removeprefix('census_')}-{year}.json"])[str(year)]
    if sha256_json(evidence) != sha256_json(plan["entries"][0]["provider_evidence"]):
        raise ValueError("capture differs from reviewed provider evidence")

    def acquire(*, source_id, vintage, output):
        if source_id != source or vintage != year:
            raise ValueError("capture scope mismatch")
        write_snapshot(output, evidence["snapshot"])
        return evidence["snapshot"]

    return acquire


def origin(review, materialized_at):
    if not utc(review["freshness"]["reviewed_at"]) <= utc(materialized_at) <= datetime.now(timezone.utc):
        raise ValueError("invalid capture materialization time")
    return {"mode": MODE, "review_sha256": sha256_json(review),
            "archive_sha256": review["verification"]["archive_sha256"],
            "started_at": review["started_at"], "completed_at": review["completed_at"],
            "materialized_at": materialized_at}


def creation_time(pin):
    member = pin["members"]["snapshot"]
    return member["evidence"].get("capture_origin", {}).get("materialized_at", member["retrieved_at"])
