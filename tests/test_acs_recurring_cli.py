"""Offline monthly entry points. Only transport and remote persistence are simulated."""
from copy import deepcopy
import json
import os
from pathlib import Path
import shlex
import sys

import pytest
import yaml

from core.source_artifacts import github_release as github
from core.source_artifacts.storage import LocalArtifactResolver
from jobs.monthly_refresh import acs_family_resolution as family, acs_history_family as history
from jobs.monthly_refresh import acs_hosted, acs_monthly, acs_scope, cohort, cohort_plan_store, cohort_promotion_hosted
from jobs.monthly_refresh.acs_attestation import verify
from test_acs_boundary_hardening import AuthorityAPI
from test_acs_historical_materialization import (
    accept, build, inventory, main_governance, make_family, parent, record, registry, scope,
)
from test_phase2_full_cohort import result, resolution


def workflow_command(workflow, job, module, **values):
    jobs = yaml.safe_load(Path(f".github/workflows/{workflow}.yml").read_text())["jobs"]
    step, = [s for s in jobs[job]["steps"] if module + " " in s.get("run", "")]
    assert step["env"]["GITHUB_TOKEN"] == "${{ github.token }}"
    script = step["run"]
    command, = [line.strip() for line in script.replace("\\\n", " ").splitlines()
                if line.strip().startswith("python -m " + module + " ")]
    for key, value in values.items():
        command = command.replace(key, str(value))
    return shlex.split(command)[2:]


class Monthly:
    def __init__(self, tmp, patch, inputs, manifest):
        self.tmp = tmp
        self.patch = patch
        self.inputs = inputs
        self.gov = inputs["governance"]
        logical = record(tmp / "logical", manifest, tmp)
        inputs["records"][logical["object_id"]] = logical
        inputs["paths"][logical["object_id"]] = tmp / "logical"
        self.acs = history.resolution_record(artifact=tmp / "logical", catalog_record=logical, **inputs)
        self.catalog = {"immutable_records": list(inputs["records"].values())}
        self.resolver = LocalArtifactResolver({
            f"artifact://source/{r['metadata']['source_id']}/{aid}": inputs["paths"][aid]
            for aid, r in inputs["records"].items()})
        for p in inputs["parents"]:
            source = p["source_id"]
            inputs["records"][p["artifact_id"]]["metadata"]["provider_release_id"] = self.gov.current_state(source)["state_id"]
        patch.setenv("GITHUB_TOKEN", "fixture")
        patch.setenv("GITHUB_REPOSITORY", "fixture/repo")
        patch.setattr(github.GitHubCatalogCAS, "read", lambda cas: (self.catalog, "oid"))
        patch.setattr(github, "GitHubReleaseArtifactResolver", lambda *args: self.resolver)
        patch.setattr(family, "GitHubReleaseArtifactResolver", github.GitHubReleaseArtifactResolver)
        patch.setattr("urllib.request.build_opener", lambda *args: acs_scope._READERS[self.gov].opener)
        patch.setattr(history, "publish_family", lambda **kw: {
            "artifact": tmp / "logical", "record": logical, "reused": True})
        patch.setattr(family.GitHubFamilyResolutionStore, "put", lambda _, value, **kw: (value, False))
        self.results = {s: result(s) for s in cohort.REQUIRED_SOURCES}
        for source, state in self.acs["context"]["historical_states"].items():
            member = state["inventory"]["parents"][-1]
            self.results[source].update(candidate_artifact_id=member["artifact_id"],
                artifact_content_hash=member["artifact_content_hash"], package_sha256=member["package_sha256"])
        self.bps = resolution("bps", {"census_bps", "census_bps_provisional"})
        self.bps["record"]["provider_discovery_performed"] = False

    def source(self, source, mode="normal", cycle="cycle"):
        from jobs.monthly_refresh.source_inputs import FilePinStore

        master = yaml.safe_load(Path(".github/workflows/monthly-refresh-production.yml").read_text())
        job = master["jobs"][source.replace("_", "-")]
        assert job["with"]["governed_reuse"] is True
        args = workflow_command("acs-monthly-source", "execute", "jobs.monthly_refresh.acs_hosted",
            **{"$GITHUB_REPOSITORY": "fixture/repo", "$DURABLE_AUTHORITY_BRANCH": "main", "$RUNNER_TEMP": self.tmp,
               "${{ inputs.governed_reuse && '--governed-reuse' || '' }}": "--governed-reuse",
               "${{ inputs.source_id }}": source, "${{ inputs.cycle_id }}": cycle,
               "${{ inputs.invocation_mode }}": mode})
        self.patch.setattr(sys, "argv", args)
        self.patch.setattr(acs_hosted, "GitHubPinStore", lambda *args: FilePinStore(self.tmp))
        recorded = []
        self.patch.setattr(acs_hosted.GitHubCycleResultStore, "put", lambda _, value: recorded.append(value))
        self.patch.setattr(acs_hosted, "execute_product", lambda **kw: pytest.fail("unexpected acquisition"))
        assert acs_hosted.main() == 0
        result = json.loads((self.tmp / "result.json").read_text())
        assert [r["result"] for r in recorded] == ([] if mode == "replay" else [result])
        return result

    def barrier(self):
        args = ["cohort", "barrier", "--cycle-json", str(self.tmp / "cycle"),
                "--output", str(self.tmp / "physical.json")]
        (self.tmp / "cycle").write_text(json.dumps({"cycle_id": self.results["redfin"]["cycle_id"], "invocation_mode": "normal"}))
        for source, item in self.results.items():
            path = self.tmp / (source + ".json")
            path.write_text(json.dumps(item))
            args.extend(["--result", str(path)])
        self.patch.setattr(sys, "argv", args)
        assert cohort.main() == 0
        return json.loads((self.tmp / "physical.json").read_text())

    def resolve(self):
        ids = {r["source_id"]: r["candidate_artifact_id"] for r in self.barrier()["candidates"]}
        args = workflow_command("acs-family-resolution", "resolve", "jobs.monthly_refresh.acs_family_resolution",
            **{"$GITHUB_REPOSITORY": "fixture/repo", "$DURABLE_AUTHORITY_BRANCH": "main", "$RUNNER_TEMP": self.tmp,
               "${{ inputs.acs1_artifact_id }}": ids["census_acs1"],
               "${{ inputs.acs5_artifact_id }}": ids["census_acs5"]})
        self.patch.setattr(sys, "argv", args)
        assert family.main() == 0
        return json.loads((self.tmp / "acs-family-resolution.json").read_text())

    def plan(self, acs):
        self.barrier()
        (self.tmp / "acs.json").write_text(json.dumps(acs))
        (self.tmp / "bps.json").write_text(json.dumps(self.bps))
        args = workflow_command("monthly-refresh-production", "logical-cohort-plan", "jobs.monthly_refresh.cohort",
            **{"$GITHUB_REPOSITORY": "fixture/repo", "$RUNNER_TEMP": self.tmp})
        self.patch.setattr(sys, "argv", args)
        assert cohort.main() == 0
        return json.loads((self.tmp / "logical-plan.json").read_text())


@pytest.fixture
def monthly(tmp_path, monkeypatch):
    return Monthly(tmp_path, monkeypatch, *make_family(tmp_path, "production"))


def test_monthly_acquisitions_resolve_complete_parents(monthly):
    monthly.catalog["accepted"] = {"source": {"acs": monthly.acs["output_artifact_id"]}}
    monthly.patch.setattr(history, "build_family", lambda **kw: pytest.fail("unnecessary build"))
    monthly.patch.setattr(history, "publish_family", lambda **kw: pytest.fail("unnecessary publication"))
    assert monthly.resolve()["record"] == monthly.acs


def test_workflow_logical_plan(monthly):
    plan = monthly.plan({"record": monthly.acs})
    assert len(plan["physical_candidates"]) == 12
    assert len(plan["sources"]) == 10
    assert "fred_unemp" in plan["logical_source_inventory"]
    assert cohort_plan_store.validate_durable_plan(plan) == plan


def test_promotion_after_plan_commit(monthly):
    validation = dict(governance=monthly.gov, catalog=monthly.catalog, resolver=monthly.resolver)
    plan = monthly.plan(monthly.resolve())
    api = AuthorityAPI()
    cohort_plan_store.GitHubCohortPlanStore(api, "main").put(plan, acs_proof=verify(plan, **validation))
    original = acs_scope._READERS[monthly.gov].opener
    current = deepcopy(original)
    current.tip = api.tip
    read = current.open
    current.open = lambda req: (original.open(req) if req.full_url.endswith("?ref=" + original.tip)
                                else read(req))
    monthly.patch.setattr("urllib.request.build_opener", lambda *args: current)
    stored, *_ = cohort_promotion_hosted._durable_inputs(api, "main", "cycle")
    validation["governance"] = acs_scope.ACSGovernance.load_production("fixture/repo", "fixture")
    verify(stored, **validation)
    retry = monthly.plan(monthly.acs)
    assert retry["plan_id"] != stored["plan_id"]
    assert cohort_plan_store.GitHubCohortPlanStore(api, "main").put(
        retry, acs_proof=verify(retry, **validation)) == (stored, False)
    current.registry["unreviewed"] = True
    validation["governance"] = acs_scope.ACSGovernance.load_production("fixture/repo", "fixture")
    with pytest.raises(ValueError, match="governance snapshot mismatch"):
        verify(stored, **validation)
    retry = monthly.plan(monthly.acs)
    with pytest.raises(ValueError, match="governance snapshot mismatch"):
        cohort_plan_store.GitHubCohortPlanStore(api, "main").put(
            retry, acs_proof=verify(retry, **validation))


def test_reject_inconsistent_or_missing_evidence(monthly):
    plan = monthly.plan(monthly.acs)
    bad = deepcopy(plan)
    bad.pop("acs_validation")
    with pytest.raises(ValueError, match="attestation"):
        cohort_plan_store.validate_durable_plan(bad)
    plan["acs_validation"]["target_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="attestation"):
        cohort_plan_store.validate_durable_plan(plan)
    monthly.acs["output_content_hash"] = "0" * 64
    with pytest.raises(ValueError, match="disagrees"):
        monthly.plan(monthly.acs)


def test_unapproved_scope_and_stale_parent(monthly):
    source = "census_acs1"
    remote = acs_scope._READERS[monthly.gov].opener.registry
    old = remote["current_scope"][source]
    remote["current_scope"][source] = "unauthorized"
    with pytest.raises(ValueError, match="superseded"):
        monthly.resolve()
    remote["current_scope"][source] = old
    member = monthly.gov.current_state(source)["inventory"]["parents"][0]
    monthly.results[source]["candidate_artifact_id"] = member["artifact_id"]
    with pytest.raises(ValueError, match="inventory member"):
        monthly.resolve()
    monthly.results[source]["candidate_artifact_id"] = monthly.results["census_acs5"]["candidate_artifact_id"]
    with pytest.raises(ValueError, match="inventory member"):
        monthly.resolve()
    with pytest.raises(ValueError, match="absent from governed"):
        monthly.plan(monthly.acs)


def test_governed_successor_with_2020_gap(tmp_path, monkeypatch):
    reg = registry()
    reg["namespace"] = "production"
    gap = acs_scope.identify(acs_scope.GAP_VERSION, {
        "schema_version": acs_scope.GAP_VERSION, "namespace": "production", "source_id": "census_acs1",
        "vintage": 2020, "provider_evidence": "synthetic unavailable", "approval_provenance": "fixture review"
    }, "evidence_id")
    reg["gap_evidence"][gap["evidence_id"]] = gap
    paths, records, parents = {}, {}, []
    for source in ("census_acs1", "census_acs5"):
        gaps = [{"vintage": 2020, "evidence_id": gap["evidence_id"]}] if source == "census_acs1" else []
        authority = scope(reg, source, start=2019, gaps=gaps)
        members = [parent(tmp_path, source, year, paths, records)
                   for year in authority["expected_available_vintages"]]
        prior = build(tmp_path, reg, inventory(authority=authority, parents=members),
                      paths, records, name=source + "-prior")["state"]
        accept(reg, prior)
        prefix = deepcopy(prior)
        next_member = parent(tmp_path, source, 2025, paths, records)
        unapproved = inventory(authority=authority, parents=members + [next_member])
        with pytest.raises(ValueError, match="approved scope"):
            build(tmp_path, reg, unapproved, paths, records, mode="UPDATE", prior=prior)
        authority = scope(reg, source, start=2019, end=2025, gaps=gaps)
        incomplete = inventory(authority=authority, parents=members)
        with pytest.raises(ValueError, match="approved scope"):
            build(tmp_path, reg, incomplete, paths, records, mode="UPDATE", prior=prior)
        successor = inventory(authority=authority, parents=members + [next_member])
        built = build(tmp_path, reg, successor, paths, records, mode="UPDATE", prior=prior, name=source)
        accept(reg, built["state"])
        assert reg["states"][prior["state_id"]] == prefix
        assert built["state"]["inventory"]["parents"][:-1] == prefix["inventory"]["parents"]
        rec = record(tmp_path / source, built["manifest"], tmp_path)
        paths[rec["object_id"]] = tmp_path / source
        records[rec["object_id"]] = rec
        parents.append({**family._identity(rec, source), "data_sha256": rec["metadata"]["data_sha256"]})
    inputs = dict(parents=parents, paths=paths, records=records, governance=main_governance(reg))
    manifest = history.build_family(output=tmp_path / "logical", **inputs)
    cli = Monthly(tmp_path, monkeypatch, inputs, manifest)
    plan = cli.plan(cli.resolve())
    states = plan["family_resolutions"]["acs"]["context"]["historical_states"]
    for source, state in states.items():
        years = [p["vintage"] for p in state["inventory"]["parents"]]
        assert years[-1] == 2025
        assert (2020 in years) == (source == "census_acs5")
    assert cohort_plan_store.validate_durable_plan(plan) == plan


AUGUST = "monthly_cycle__2026-08__a9e022a980d29cd7"


def august_metadata():
    catalog = json.loads(cohort.CATALOG.read_text())
    governance = main_governance(json.loads(Path(acs_scope.REGISTRY_PATH).read_text()))
    acs = json.loads(next(Path("config/acs_family_resolutions").glob("*9bb174c3*.json")).read_text())
    results = {p.stem: json.loads(p.read_text())["result"]
               for p in (cohort.RESULT_REGISTRY.with_suffix("") / AUGUST).glob("*.json")}
    requested = {s: (s, results[s]["candidate_artifact_id"]) for s in ("census_acs1", "census_acs5")}
    assert family.current_parents(requested, catalog, governance) == acs["parents"]
    assert catalog["accepted"]["source"]["acs"] == acs["output_artifact_id"]
    return catalog, governance, acs, results


def test_tracked_august_parent_selection():
    catalog, governance, acs, results = august_metadata()
    current = {s: (s, results[s]["candidate_artifact_id"]) for s in ("census_acs1", "census_acs5")}
    parent = next(r for r in catalog["immutable_records"] if r["object_id"] == acs["parents"][0]["artifact_id"])
    parent["metadata"]["provider_release_id"] = "stale"
    with pytest.raises(ValueError, match="resolve exactly once"):
        family.current_parents(current, catalog, governance)


@pytest.mark.skipif("R1A_PACKAGES" not in os.environ, reason="requires retained August ACS packages")
def test_retained_august_packages(tmp_path, monkeypatch):
    """Real package bytes with simulated main, no provider, scoring or remote operations."""
    from core.source_artifacts.package import extract_publication_package

    catalog, governance, acs, results = august_metadata()
    ids = {acs["output_artifact_id"], *(p["artifact_id"] for p in acs["parents"])}
    for state in acs["context"]["historical_states"].values():
        ids.update(p["artifact_id"] for p in state["inventory"]["parents"])
    records = {r["object_id"]: r for r in catalog["immutable_records"] if r["object_id"] in ids}
    assert set(records) == ids
    root = Path(os.environ["R1A_PACKAGES"])
    paths = {aid: extract_publication_package(root / r["asset_filename"], tmp_path / aid,
             expected_sha256=r["package_sha256"]) for aid, r in records.items()}
    logical = paths[acs["output_artifact_id"]]
    logical.rename(tmp_path / "logical")
    inputs = dict(governance=governance, paths=paths, records=dict(records), parents=acs["parents"])
    cli = Monthly(tmp_path, monkeypatch, inputs, json.loads((tmp_path / "logical/manifest.json").read_text()))
    cli.catalog = catalog
    assert cli.acs == acs
    monkeypatch.setattr(acs_monthly, "discover_vintages", lambda source: [2024])
    for source in ("census_acs1", "census_acs5"):
        assert cli.source(source)["candidate_artifact_id"] == results[source]["candidate_artifact_id"]
    output = august_source_set(cli, catalog, results)
    assert {s["source_id"]: s["artifact_id"] for s in output["sources"]} == catalog["accepted"]["source"]


def august_source_set(cli, catalog, results):
    from jobs.monthly_refresh.cohort_promotion import build_logical_source_set

    acs = cli.acs
    governance = cli.gov
    tmp_path = cli.tmp
    previous = json.loads((Path("config/monthly_logical_cohort_plans") / f"{AUGUST}.json").read_text())
    results["redfin"] = next(r for r in previous["physical_results"] if r["source_id"] == "redfin")
    cli.results = results
    cli.bps = previous["family_resolutions"]["bps"]
    resolved = cli.resolve()
    assert resolved["record"] == acs and resolved["candidate_reused"]
    plan = cli.plan(resolved)
    cohort_plan_store.validate_durable_plan(plan)
    # Model the historical pre-consumption boundary in memory only.
    readiness = json.loads(cohort.READINESS.read_text())
    next(r for r in readiness["records"] if r["cycle_id"] == AUGUST)["consumed"] = False
    output = build_logical_source_set(output=tmp_path / "set.json", cycle_id=AUGUST, target_month="2026-08",
        logical_plan=plan, physical_results=[r for s, r in results.items() if not s.startswith("census_acs")],
        catalog=catalog, readiness=readiness, resolution=cli.bps, acs_resolution=acs,
        family_parent_republications=[], created_at="offline", builder_git_sha="fixture",
        acs_validation=dict(governance=governance, resolver=cli.resolver))
    return output


def test_synthetic_acs_through_source_set_validation(monthly):
    """Use real non-ACS receipts with distinct synthetic inventory and package identities."""
    from core.source_artifacts.catalog import record_key

    catalog, _, _, results = august_metadata()
    for n, r in enumerate(monthly.catalog["immutable_records"], 1):
        aid = r["object_id"]
        source = r["metadata"]["source_id"]
        r["metadata"].setdefault("provider_release_id", "fixture")
        r["metadata"]["observation_max"] = "2024-12-31"
        r.update(logical_artifact_uri=f"artifact://source/{source}/{aid}", remote_repository="fixture/repo",
                 release_tag=f"source-artifact/{source}/{aid}", release_id=n, asset_id=n,
                 asset_filename=aid + ".tar", publication_receipt_id=f"fixture-{n}")
        catalog["immutable_records"].append(r)
    catalog["immutable_records"].sort(key=record_key)
    catalog["accepted"]["source"]["acs"] = monthly.acs["output_artifact_id"]
    monthly.catalog = catalog
    for key in ("census_acs1", "census_acs5"):
        results[key] = {**monthly.results[key], "cycle_id": AUGUST}
    output = august_source_set(monthly, catalog, results)
    assert len(output["sources"]) == 10
    assert {s["source_id"]: s["artifact_id"] for s in output["sources"]} == catalog["accepted"]["source"]


def test_monthly_source_reuses_installed_package_without_reacquisition(tmp_path, monkeypatch):
    import test_acs_historical_materialization as fixtures
    from jobs.monthly_refresh.source_inputs import provider_pin, FilePinStore

    create = fixtures.create_artifact

    def with_evidence(*args, **kwargs):
        release = kwargs["provider_release_id"]
        pin = provider_pin(cycle_id="original", source_id=kwargs["source_id"], provider_release_id=release,
            members={"snapshot": {"url": "fixture://original", "retrieved_at": "original", "sha256": "a" * 64}})
        return create(*args, raw_source_lineage={"cycle_id": "original", "provider_pin": pin}, **kwargs)

    monkeypatch.setattr(fixtures, "create_artifact", with_evidence)
    cli = Monthly(tmp_path, monkeypatch, *make_family(tmp_path, "production"))
    cli.catalog["accepted"] = {"source": {"acs": cli.acs["output_artifact_id"]}}
    for source in ("census_acs1", "census_acs5"):
        aid = cli.results[source]["candidate_artifact_id"]
        item = cli.inputs["records"][aid]
        item["metadata"].update(provider_release_id=f"{acs_hosted.PRODUCTS[source]}:2024", observation_max="2024-12-31")
        item["logical_artifact_uri"] = f"artifact://source/{source}/{aid}"
        monkeypatch.setattr(acs_monthly, "discover_vintages", lambda s: [2024])
        cli.results[source] = cli.source(source)
        assert cli.results[source]["candidate_artifact_id"] == aid
        assert cli.results[source]["source_change_detected"] is False
        snapshot = FilePinStore(tmp_path).get("cycle", source)["members"]["snapshot"]
        assert snapshot["retrieved_at"] == "original"
        assert snapshot["governed_reuse"]["acquisition"]["artifact_id"] == aid
        monkeypatch.setattr(acs_monthly, "discover_vintages", lambda s: pytest.fail("rediscovery"))
        for mode in ("resume", "replay"):
            assert cli.source(source, mode) == cli.results[source]
        monkeypatch.setattr(acs_monthly, "discover_vintages", lambda s: [2025, 2024])
        with pytest.raises(ValueError, match="annual review"):
            cli.source(source, cycle="next")
        assert FilePinStore(tmp_path).get("next", source) is None
    assert cli.plan(cli.resolve())["family_resolutions"]["acs"] == cli.acs


@pytest.mark.parametrize("complete", [False, True])
def test_workflow_barrier_exit_before_family_jobs(tmp_path, complete):
    """Run the actual shell handoff offline, without GitHub or provider credentials."""
    import subprocess

    jobs = yaml.safe_load(Path(".github/workflows/monthly-refresh-production.yml").read_text())["jobs"]
    steps = jobs["barrier"]["steps"]
    shell = next(step["run"] for step in steps if step.get("id") == "evidence")
    shell = shell.replace("${{ needs.laus-satisfaction-repair.result }}", "skipped")
    env = dict(PATH=str(Path(sys.executable).parent) + os.pathsep + os.environ["PATH"], PYTHONPATH=".",
               RUNNER_TEMP=str(tmp_path), GITHUB_OUTPUT=str(tmp_path / "outputs"),
               GITHUB_STEP_SUMMARY=str(tmp_path / "summary"),
               CYCLE_JSON=json.dumps({"cycle_id": "cycle", "invocation_mode": "normal"}))
    for source in cohort.REQUIRED_SOURCES:
        if not complete and source == "fred_unemp":
            continue
        key = source.removeprefix("census_").replace("bea_gdp_", "bea_").replace("fred_macro", "fred")
        env[key.upper() + "_RESULT"] = json.dumps(result(source))
    status = subprocess.run(["bash", "-e", "-c", shell], env=env)
    evidence = json.loads((tmp_path / "cohort.json").read_text())
    assert evidence["barrier_status"] == ("ready" if complete else "incomplete_retryable")
    assert (status.returncode == 0) == complete
    if complete:
        outputs = dict(line.split("=", 1) for line in (tmp_path / "outputs").read_text().splitlines())
        for key in ("acs1_artifact_id", "acs5_artifact_id"):
            assert jobs["resolve-acs-family"]["with"][key] == "${{ needs.barrier.outputs." + key + " }}"
            assert outputs[key] == result("census_" + key[:4])["candidate_artifact_id"]
