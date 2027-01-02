"""Replay independently adopted acquisition inputs from disposable Git history."""
from copy import deepcopy
from pathlib import Path

import pytest

from core.source_artifacts.hashing import write_canonical_json
from core.source_artifacts.package import extract_publication_package
from jobs.monthly_refresh import acs_annual as annual, acs_capture_input as capture
from jobs.monthly_refresh import acs_backfill as backfill, acs_readiness_discover as discovery
from jobs.monthly_refresh.source_inputs import provider_pin
from test_acs_annual import Local, ONE, FIVE, checkout, commit, persist_pin
from test_acs_capture_input import setup_capture


def acquire(stage, monkeypatch, source, year, defect=None, *, prior_checkout=None):
    stage.mkdir()
    h, api = setup_capture(stage, monkeypatch, source, year)
    if prior_checkout:
        # Same product/vintage, different separately reviewed authority and cycle.
        h.plan["capture"]["freshness"]["reviewer"] = "second reviewer"
        h.plan.pop("plan_id")
        h.plan = backfill._identified(backfill.PLAN_VERSION, h.plan, "plan_id")
    out = h.execute(capture_api=api)[0]
    root = prior_checkout or checkout(stage)
    review = root / capture.review_path(source, year)
    review.parent.mkdir(exist_ok=True)
    evidence = root / capture.provider_path(source, year)
    evidence.write_bytes(api.adopted)
    adopted = deepcopy(h.plan["capture"])
    if defect == "review":
        adopted["freshness"]["reviewer"] = "substituted"
    if defect != "missing":
        write_canonical_json(review, adopted)
    plan = review.parent / "approved.json"
    if defect == "provider":
        evidence.write_bytes(api.adopted + b" ")
    if defect == "plan":
        h.plan["code_commit"] = "9" * 40
    if defect == "ambiguous":
        write_canonical_json(review.parent / "other.json", h.plan)
    if defect != "no_plan":
        write_canonical_json(plan, h.plan)
    commit(root, "Adopt evidence, review and plan")
    pin = out["pin"]
    if defect in ("stripped", "rehash"):
        members = deepcopy(pin["members"])
        origin = members["snapshot"]["evidence"].pop("capture_origin")
        if defect == "rehash":
            members["snapshot"]["evidence"]["capture_origin"] = {**origin, "archive_sha256": "0" * 64}
        pin = provider_pin(cycle_id=pin["cycle_id"], source_id=source,
                           provider_release_id=pin["provider_release_id"], members=members)
    persist_pin(root, pin)
    package = stage / "published.tar"
    package.write_bytes(h.api.asset_bytes[22])
    record = h.api.catalog["immutable_records"][0]
    path = extract_publication_package(package, stage / "published", expected_sha256=record["package_sha256"])
    if defect in ("stripped", "rehash"):
        manifest = backfill.read_json(path / "manifest.json")
        manifest["raw_source_lineage"]["provider_pin"] = pin
        write_canonical_json(path / "manifest.json", manifest)
    return root, evidence, path, record


@pytest.mark.parametrize("first", [ONE, FIVE])
def test_capture_to_annual(tmp_path, monkeypatch, first):
    local = Local(tmp_path)
    other = FIVE if first == ONE else ONE
    for source, year in [(first, 2025), (first, 2026), (other, 2025)]:
        root, evidence, path, record = acquire(tmp_path / f"{source}-{year}", monkeypatch, source, year)
        local.records[record["object_id"]] = record
        local.paths[record["object_id"]] = path
        args = dict(source=source, vintage=year, reviewer="owner", evidence=evidence, root=root)
        scope = annual.propose_scope(local.governance, local.catalog, **args)
        local.reg["scopes"][scope["authority_id"]] = scope
        prior = deepcopy(local.reg)
        result = annual.prepare(**args, governance=local.governance, catalog=local.catalog,
                                resolver=local, workspace=root.parent / "update")
        assert local.reg == prior
        artifact = root.parent / "update/artifact"
        local.register(artifact, annual.bootstrap.read_json(artifact / "manifest.json"))
        local.reg = annual.installation(local.governance, result, local.catalog)["registry"]
        unchanged = FIVE if source == ONE else ONE
        for field in ("current_state", "current_scope"):
            assert local.reg[field][unchanged] == prior[field][unchanged]
        assert local.catalog["accepted"]["source"]["acs"] == "august"


def replay(root, evidence, manifest):
    backfill.verify_published_pin(root=root, manifest=manifest, source_id=ONE, vintage=2027,
                                  cycle_id=manifest["raw_source_lineage"]["cycle_id"],
                                  evidence=backfill.read_json(evidence)["2027"])


@pytest.mark.parametrize("defect", [
    "missing", "review", "plan", "no_plan", "provider", "ambiguous", "stripped", "rehash",
])
def test_reject_contradictory_authority(tmp_path, monkeypatch, defect):
    root, evidence, path, _ = acquire(tmp_path / "stage", monkeypatch, ONE, 2027, defect)
    with pytest.raises(ValueError):
        replay(root, evidence, backfill.read_json(path / "manifest.json"))


def test_same_vintage_replacement_and_lineage(tmp_path, monkeypatch):
    root, evidence, path, _ = acquire(tmp_path / "stage", monkeypatch, ONE, 2027)
    manifest = backfill.read_json(path / "manifest.json")
    saved = tmp_path / "retained.json"
    saved.write_bytes(evidence.read_bytes())
    _, new_evidence, new_path, _ = acquire(tmp_path / "next", monkeypatch, ONE, 2027, prior_checkout=root)
    replacement = backfill.read_json(new_path / "manifest.json")
    new_cycle = replacement["raw_source_lineage"]["cycle_id"]
    assert new_cycle != manifest["raw_source_lineage"]["cycle_id"]
    replay(root, new_evidence, replacement)
    replay(root, saved, manifest)
    for field, value in (("artifact_created_at", "2022-01-01T00:00:00Z"), ("git_sha", "f" * 40)):
        with pytest.raises(ValueError):
            replay(root, saved, {**manifest, field: value})
    altered = deepcopy(manifest)
    altered["raw_source_lineage"]["cycle_id"] = new_cycle
    with pytest.raises(ValueError, match="cycle"):
        replay(root, saved, altered)
    altered = deepcopy(manifest)
    altered["raw_source_lineage"]["provider_pin"]["pin_id"] = "substituted"
    with pytest.raises(ValueError, match="durable"):
        replay(root, saved, altered)
    substituted = backfill.read_json(saved)
    substituted["2027"]["snapshot_sha256"] = "0" * 64
    write_canonical_json(evidence, substituted)
    with pytest.raises(ValueError, match="plan"):
        replay(root, evidence, manifest)


@pytest.mark.parametrize("defect,raw", [(None, False), (None, True), ("missing", False), ("review", True)])
def test_readiness_replay(tmp_path, monkeypatch, defect, raw):
    root, evidence, path, record = acquire(tmp_path / "stage", monkeypatch, ONE, 2027, defect)
    local = tmp_path / "retained"
    local.mkdir()
    (local / "parent.tar").write_bytes((path.parent / "published.tar").read_bytes())
    catalog = local / "catalog.json"
    write_canonical_json(catalog, {"immutable_records": [record]})
    spec = {"ranges": {ONE: [2027, 2027]}, "catalog": str(catalog),
            "evidence": {f"{ONE}:2027": str(evidence)}, "accepted_august": {}}
    monkeypatch.setattr(discovery, "repository_inputs", lambda _: spec)
    snapshot = backfill.read_json(evidence)["2027"]["snapshot"]
    if raw:
        backfill.write_snapshot(local / "snapshot", snapshot)
    output = tmp_path / "discovery"
    report = discovery.discover(root, [local], output)
    assert report["packages"][0]["status"] == "package_verified"
    pins = backfill.read_json(output / "inputs.json")["pins"]
    if defect:
        assert pins == []
        assert not (output / "snapshots").exists()
    else:
        assert len(pins) == 1
        assert backfill.read_json(Path(pins[0]["members"]["snapshot"])) == snapshot
