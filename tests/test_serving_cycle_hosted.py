"""Offline workflow, manifest and durable serving recovery checks."""
import json
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from core.source_artifacts.catalog import empty_catalog
from core.source_artifacts.serving_market import validate_serving_manifest
from jobs.monthly_refresh import serving_hosted as hosted

CYCLE = "monthly_cycle__2031-04__0123456789abcdef"
MARKET = "market__2031-04__r1__" + "a" * 16


def workflow_args(root, cycle=CYCLE, intent="preflight", sha="a" * 40):
    workflow = yaml.safe_load(Path(".github/workflows/serving-market-promotion.yml").read_text())
    steps = workflow["jobs"]["serving"]["steps"]
    assert steps[0]["with"]["ref"] == "${{ github.sha }}"
    step = next(s for s in steps if "serving_hosted" in s.get("run", ""))
    assert step["env"]["LOCAL_CYCLE"] == "${{ inputs.local_cycle }}"
    # Capture the actual module invocation without running a hosted job.
    script = 'git() { echo ' + "a" * 40 + '; }\npython() { printf "%s\\n" "$@"; }\n'
    return subprocess.check_output(["bash", "-ec", script + step["run"].split("\ncat ")[0]],
        env=dict(GITHUB_SHA=sha, GITHUB_REPOSITORY="fixture/repo", RUNNER_TEMP=str(root),
                 GITHUB_STEP_SUMMARY="/dev/null", LOCAL_CYCLE=cycle, INTENT=intent,
                 AUTHORIZATION="token"), text=True).splitlines()


def test_dispatch(tmp_path):
    for kwargs in (dict(cycle=""), dict(sha="b" * 40), dict(intent="live")):
        with pytest.raises(subprocess.CalledProcessError):
            workflow_args(tmp_path, **kwargs)
    args = workflow_args(tmp_path, "", "live")
    assert "--local-cycle" not in args
    assert args[-3:] == ["--live", "--authorization-token", "token"]


def entry(kind, oid, n, **metadata):
    return dict(object_type=kind, object_id=oid, logical_artifact_uri=f"artifact://{kind}/{oid}",
                remote_repository="fixture/repo", release_tag=f"{kind}/{oid}", release_id=n,
                asset_id=n, asset_filename=oid+".tar", package_sha256="a"*64,
                artifact_content_hash="b"*64, publication_receipt_id=f"receipt-{n}",
                publication_state="published_immutable_verified", metadata=metadata)


def test_preparation_and_recovery(tmp_path, monkeypatch):
    catalog = empty_catalog()
    catalog["accepted"].update(canonical_market=MARKET, source_set="set")
    records = catalog["immutable_records"]
    records.extend([entry("canonical_market", MARKET, 1, source_set_id="set"),
                    entry("source_set", "set", 2, cycle_id=CYCLE)])
    cas, store, api = Mock(), Mock(), Mock()
    cas.read.return_value = catalog, "oid"
    store.read.return_value = None, None
    def persist(plan, *_):
        store.read.return_value = plan, "oid"
    store.write.side_effect = persist
    for name, obj in (("GitHubCatalogCAS", cas), ("GitHubJSONCAS", store), ("GitHubAPI", api)):
        monkeypatch.setattr(hosted, name, Mock(return_value=obj))
    db = tmp_path / "market.duckdb"
    db.write_bytes(b"fixture")
    (tmp_path / "canonical-market.json").write_text(json.dumps(dict(
        market_artifact_id=MARKET, database_sha256=hosted.sha256_file(db), built_at="offline")))
    extract = Mock(return_value=tmp_path)
    monkeypatch.setattr(hosted, "_extract_exact", extract)
    monkeypatch.setattr(hosted, "build_candidate", Mock(return_value=db))
    monkeypatch.setattr(hosted, "validate_snapshot_path", lambda _: dict(status="passed", row_count=1))
    def publish(**kw):
        rec = entry("serving_market", kw["object_id"], 3, **kw["metadata"])
        rec.update(artifact_content_hash=kw["content_hash"], package_sha256=hosted.sha256_file(kw["package"]))
        records.insert(1, rec)
        return rec
    monkeypatch.setattr(hosted, "_publish_object", publish)
    def prepare(cycle):
        args = workflow_args(tmp_path, cycle)
        assert args[:2] == ["-m", "jobs.monthly_refresh.serving_hosted"]
        monkeypatch.setattr(sys, "argv", args[1:])
        hosted.main()
    with pytest.raises(ValueError, match="cycle mismatch"):
        prepare(CYCLE[:-1] + "0")
    extract.assert_not_called()
    prepare(CYCLE)
    root = tmp_path / "serving"
    manifest = validate_serving_manifest(json.loads((root / "serving-market.json").read_text()))
    assert manifest["builder_git_sha"] == "a"*40
    assert manifest["validation"]["cycle_id"] == CYCLE
    assert manifest["validation"]["reporting_month"] == "2031-04"
    for key in ("cycle_id", "reporting_month"):
        with pytest.raises(hosted.PublicationError):
            validate_serving_manifest({**manifest, "validation": {**manifest["validation"], key: "stale"}})

    target = records[1]
    api.request.return_value = (dict(tag_name=target["release_tag"],
        assets=[dict(id=3, name=target["asset_filename"])]), None)
    api.download_asset.side_effect = lambda _, dest: shutil.copyfile(root / "serving-market.tar", dest)
    token = json.loads((tmp_path / "serving-report.json").read_text())["authorization_token"]
    def live(name):
        return hosted.run(api=api, branch="main", workspace=tmp_path/name, git_sha="a"*40,
                          mutate=True, supplied_authorization=token)
    records.insert(2, entry("serving_market", "unexpected", 4, canonical_market_artifact_id=MARKET))
    catalog["accepted"]["serving_market"] = "unexpected"
    with pytest.raises(hosted.IdentityCollisionError):
        live("stale")
    cas._write.assert_not_called()
    catalog["accepted"]["serving_market"] = None
    with pytest.raises(hosted.PublicationError, match="did not persist"):
        live("lost")
    # Simulate a successful CAS followed by interrupted proof and a fresh retry.
    catalog["accepted"]["serving_market"] = target["object_id"]
    assert live("retry")["accepted_transition_changed"] is False
    cas._write.assert_called_once()
    (root / "serving-market.tar").write_bytes(b"corrupt")
    with pytest.raises(hosted.PublicationError, match="package receipt"):
        live("corrupt")

    # Exercise the governed monthly reader up to the annual materialization boundary.
    from jobs.monthly_refresh import local
    from regime import local_acs5_cycle, local_acs5_successor

    aggregate = {"aggregate_id": local.INITIAL_ID}
    annual = entry(local.KIND, local.INITIAL_ID, 5)
    annual["artifact_content_hash"] = hosted.sha256_json(aggregate)
    records.insert(1, annual)
    catalog["accepted"][local.KIND] = local.INITIAL_ID
    resolver = Mock()
    resolver.resolve.return_value = tmp_path / "retry" / "post-transition-proof" / "serving"
    monkeypatch.setattr(local_acs5_successor, "resolved_package",
                        lambda *_: (aggregate, tmp_path / "annual"))
    class AnnualBoundary(Exception):
        pass

    monkeypatch.setattr(local_acs5_cycle, "materialize_annual_aggregate",
                        Mock(side_effect=AnnualBoundary))
    with pytest.raises(ValueError, match="accepted serving identity"):
        local.monthly(catalog=catalog, resolver=resolver, cycle=CYCLE,
                      serving_id="unexpected", workspace=tmp_path/"stale-local")
    with pytest.raises(AnnualBoundary):
        local.monthly(catalog=catalog, resolver=resolver, cycle=CYCLE,
                      serving_id=target["object_id"], workspace=tmp_path/"local")
