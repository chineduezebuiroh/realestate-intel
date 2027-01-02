"""Disposable catalogs, synthetic provider responses and real physical packages."""
from copy import deepcopy
from pathlib import Path
import subprocess

import pytest

import test_acs_historical_materialization as fixture
from test_acs_backfill import Transport, MemoryAPI, IDENTITY, missing
from core.source_artifacts.hashing import write_canonical_json, sha256_json
from jobs.monthly_refresh import acs_annual as annual, acs_history_family as family
from jobs.monthly_refresh import acs_backfill as backfill
from jobs.monthly_refresh.source_inputs import pin_path
from jobs.monthly_refresh.acs_monthly import candidate
from jobs.monthly_refresh.acs_scope import ACSGovernance, identify, GAP_VERSION
from sources.census_acs.artifact import CONFIG_PATHS, geography_plan
from sources.census_acs.historical import preflight

ONE, FIVE = "census_acs1", "census_acs5"
CLOCK = "2026-11-01T00:00:00Z"


def commit(root, message):
    subprocess.run(["git", "add", "config"], cwd=root, check=True)
    subprocess.run(["git", "-c", "user.name=fixture", "-c", "user.email=test@example.invalid",
                    "commit", "-qm", message], cwd=root, check=True)


def checkout(stage):
    root = stage / "checkout"
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    for name in CONFIG_PATHS:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(Path(name).read_bytes())
    return root


def persist_pin(root, pin):
    durable = root / pin_path(pin["cycle_id"], pin["source_id"])
    durable.parent.mkdir(parents=True)
    write_canonical_json(durable, pin)
    commit(root, "Persist acquisition pin")


class Local:
    def __init__(self, root):
        self.root = root
        self.reg = fixture.registry()
        self.records = {}
        self.paths = {}
        gap = identify(GAP_VERSION, dict(schema_version=GAP_VERSION, namespace="test_only",
                       source_id=ONE, vintage=2020, provider_evidence="ordinary gap",
                       approval_provenance="reviewed"), "evidence_id")
        self.reg["gap_evidence"][gap["evidence_id"]] = gap
        for source in (ONE, FIVE):
            gaps = [{"vintage": 2020, "evidence_id": gap["evidence_id"]}] if source == ONE else []
            scope = fixture.scope(self.reg, source, start=2019, gaps=gaps)
            parents = [fixture.parent(root, source, y, self.paths, self.records)
                       for y in scope["expected_available_vintages"]]
            for parent in parents:
                r = self.records[parent["artifact_id"]]
                r["metadata"]["provider_release_id"] = f"{annual.PRODUCTS[source]}:{parent['vintage']}"
                r["metadata"]["observation_max"] = f"{parent['vintage']}-12-31"
                r["logical_artifact_uri"] = f"artifact://source/{source}/{r['object_id']}"
            inv = fixture.inventory(authority=scope, parents=parents)
            result = fixture.build(root, self.reg, inv, self.paths, self.records, name=source)
            fixture.accept(self.reg, result["state"])
            self.register(root / source, result["manifest"])
        self.reg["current_compatibility_authorization"] = "retained"
        self.reg["compatibility_authorizations"] = {"retained": deepcopy(self.reg["current_scope"])}

    def resolve(self, uri):
        return self.paths[uri.split("/")[-1]]

    @property
    def governance(self):
        return ACSGovernance.from_fixture(self.reg)

    @property
    def catalog(self):
        return {"immutable_records": list(self.records.values()), "accepted": {"source": {"acs": "august"}}}

    def register(self, path, manifest):
        record = fixture.record(path, manifest, self.root)
        record["metadata"]["provider_release_id"] = manifest["provider_release_id"]
        record["metadata"]["observation_max"] = manifest["observation_max"]
        record["logical_artifact_uri"] = manifest["artifact_uri"]
        self.paths[record["object_id"]] = path
        self.records[record["object_id"]] = record

    def stage(self, source, year):
        stage = self.root / f"stage-{source}-{year}"
        stage.mkdir()
        plan, excluded = geography_plan()
        e = preflight(source_id=source, vintage=year, plan=plan, excluded=excluded,
                      transport=Transport(source, year))
        evidence = stage / "evidence.json"
        write_canonical_json(evidence, e)

        def acquire(output, **kwargs):
            write_canonical_json(output, e["snapshot"])
            return e["snapshot"]

        root = checkout(stage)
        acquisition = backfill.make_plan(source_id=source, vintages=[year], batch_size=1,
            identity=IDENTITY, code_commit="a" * 40, inventory=[missing(year)],
            geography=plan, excluded=excluded, evidence={str(year): e},
            authority={"repository": backfill.REPOSITORY, "branch": "main", "commit": "a" * 40})
        reviews = root / "config/acs_backfill_reviews"
        reviews.mkdir()
        write_canonical_json(reviews / "plan.json", acquisition)
        commit(root, "Adopt traditional acquisition plan")
        cycle = backfill.cycle_identity(acquisition["plan_id"], source, year)
        pin, paths = backfill.exact_pin(
            cycle_id=cycle, source_id=source, vintage=year, workspace=stage,
            evidence=e, geography=plan, excluded=excluded, acquire=acquire, retrieved_at=CLOCK)
        persist_pin(root, pin)
        manifest = candidate(git_sha=acquisition["code_commit"], pin=pin, paths=paths,
                             output=stage / "new", cycle_id=cycle, artifact_created_at=CLOCK)["manifest"]
        self.register(stage / "new", manifest)
        args = dict(source=source, vintage=year, reviewer="owner", evidence=evidence, root=root)
        scope = annual.propose_scope(self.governance, self.catalog, **args)
        self.reg["scopes"][scope["authority_id"]] = scope
        return dict(**args, workspace=stage / "update", resolver=self, governance=self.governance,
                    catalog=self.catalog)


@pytest.fixture
def local(tmp_path):
    return Local(tmp_path)


def monthly_inputs(local):
    return family.resolve_inputs(parents=[annual.current_parent(s, local.governance, local.catalog)
                                          for s in (ONE, FIVE)], catalog=local.catalog,
                                 governance=local.governance, resolver=local)


def test_three_transitions_monthly_and_replay(local):
    original = deepcopy(local.reg)
    august = monthly_inputs(local)
    data, lineage, context = family.reconstruct_family(**august)
    for source, year in [(ONE, 2025), (FIVE, 2025), (ONE, 2026)]:
        other = FIVE if source == ONE else ONE
        args = local.stage(source, year)
        prior = deepcopy(local.reg)
        result = annual.prepare(**args)
        artifact = args["workspace"] / "artifact"
        local.register(artifact, annual.bootstrap.read_json(artifact / "manifest.json"))
        delta = annual.installation(local.governance, result, local.catalog)
        assert sha256_json(local.reg) == delta["expected_registry_sha256"]
        local.reg = delta["registry"]
        assert local.reg["current_state"][other] == prior["current_state"][other]
        assert local.reg["current_scope"][other] == prior["current_scope"][other]
        for key in ("gap_evidence", "scopes", "compatibility_authorizations", "current_compatibility_authorization"):
            assert local.reg[key] == prior[key]
        assert all(local.reg["states"][k] == v for k, v in prior["states"].items())
        for product in (ONE, FIVE):
            old = original["current_scope"][product]
            assert local.governance.compatibility_scope(product, old, Path(".")) == original["scopes"][old]
        assert 2020 not in [p["vintage"] for p in local.governance.current_state(ONE)["inventory"]["parents"]]
        with pytest.raises(ValueError, match="stale"):
            annual.installation(local.governance, result, local.catalog)
        selected = monthly_inputs(local)
        assert result["artifact_id"] in [p["artifact_id"] for p in selected["parents"]]
        monthly, winners, _ = family.reconstruct_family(**selected)
        assert str(max(monthly.date)) == f"{year}-12-31"
        assert set(winners.loc[winners.provider_vintage == year, "winning_physical_source_id"]) == {ONE}
        assert local.catalog["accepted"]["source"]["acs"] == "august"
    replay = family.reconstruct_family(**august)
    assert replay[0].equals(data) and replay[1].equals(lineage) and replay[2] == context


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    instance = Local(tmp_path_factory.mktemp("annual"))
    args = instance.stage(ONE, 2025)
    result = annual.prepare(**args)
    return instance, args, result


def test_reject_invalid_transitions(prepared, tmp_path):
    instance, args, result = prepared
    for year in (2024, 2026, 2025.0):
        with pytest.raises(ValueError):
            annual.prepare(**{**args, "vintage": year})
    with pytest.raises(ValueError):
        annual.prepare(**{**args, "reviewer": "other"})
    with pytest.raises(ValueError, match="registration"):
        annual.installation(instance.governance, result, instance.catalog)
    catalog = deepcopy(instance.catalog)
    catalog["immutable_records"].append(catalog["immutable_records"][-1])
    with pytest.raises(ValueError, match="exactly one"):
        annual.prepare(**{**args, "catalog": catalog})
    drift = tmp_path / "changed.json"
    evidence = annual.bootstrap.read_json(args["evidence"])
    evidence["variables"]["B01003_001E"]["concept"] = "housing"
    write_canonical_json(drift, evidence)
    with pytest.raises(ValueError):
        annual.prepare(**{**args, "evidence": drift})
    for field in ("governed_gaps", "config_hashes", "approval_provenance", "expected_available_vintages"):
        reg = deepcopy(instance.reg)
        reg["scopes"][result["state"]["inventory"]["authority_id"]][field] = None
        with pytest.raises(ValueError):
            annual.prepare(**{**args, "governance": ACSGovernance.from_fixture(reg)})
    for attack in ("remove", "replace", "reorder"):
        altered = deepcopy(result)
        parents = altered["state"]["inventory"]["parents"]
        if attack == "remove":
            parents.pop(0)
        elif attack == "replace":
            parents[0]["artifact_id"] = "changed"
        else:
            parents.reverse()
        with pytest.raises(ValueError):
            annual.installation(instance.governance, altered, instance.catalog)


class Release(MemoryAPI):
    def request(self, method, url, **kwargs):
        if url == "":
            return {"id": 1, "full_name": self.repository, "permissions": {"push": True}}, {}
        if url.startswith("/releases?"):
            return ([deepcopy(self.release)] if self.release and url.endswith("page=1") else []), {}
        return super().request(method, url, **kwargs)


@pytest.mark.parametrize("failure", ["prepare", "upload", "finalize", "registration"])
def test_recovery_exact_release(prepared, tmp_path, failure):
    from jobs.monthly_refresh import acs_annual_publication as hosted
    from core.source_artifacts.publication import PublicationError
    from core.source_artifacts.catalog import add_record
    instance, args, result = prepared
    api = Release()
    workspace = args["workspace"]
    metadata = hosted.pub._metadata(workspace / "artifact", result, "a" * 40)
    payload = (workspace / "candidate.tar").read_bytes()
    api.fail_at = failure
    def publish():
        return hosted._publish(api, result, metadata, payload, tmp_path, lambda: None)
    if failure != "registration":
        with pytest.raises(PublicationError):
            publish()
    receipt = publish()
    record = hosted.pub._record(receipt)
    updated = hosted._transition(api.catalog, "a" * 40, record, receipt)
    assert add_record(updated, record, receipt) == updated
    assert updated["accepted"] == api.catalog["accepted"]
    assert len([op for op in api.writes if op[0] == "POST"]) == 2
    assert len([op for op in api.writes if op[0] == "PATCH"]) == 1
    assert hosted.pub.read(tmp_path / "receipt") == receipt
    api.asset_bytes[22] = b"corrupt"
    from core.source_artifacts.validation import ArtifactValidationError
    with pytest.raises(ArtifactValidationError, match="SHA-256"):
        hosted.pub.verify_remote(api, receipt, metadata, result, tmp_path)
    api.release["id"] += 1
    with pytest.raises(ValueError, match="journal conflict"):
        hosted._select(api, api.release["tag_name"], tmp_path)


def test_installed_state_with_recurring_monthly_cli(prepared, tmp_path, monkeypatch):
    """Integration gate on the R1A checkout. No production packages or network."""
    from types import SimpleNamespace
    from jobs.monthly_refresh import acs_hosted, acs_family_resolution, acs_monthly
    from jobs.monthly_refresh.source_inputs import FilePinStore
    from core.source_artifacts import github_release
    if not hasattr(acs_hosted, "reuse_governed"):
        pytest.skip("hosted monthly reuse requires R1A (#338)")
    original, args, result = prepared
    local = deepcopy(original)
    family.build_family(output=tmp_path / "august", artifact_created_at=CLOCK, **monthly_inputs(local))
    manifest = annual.bootstrap.read_json(tmp_path / "august/manifest.json")
    local.register(tmp_path / "august", manifest)
    artifact = args["workspace"] / "artifact"
    local.register(artifact, annual.bootstrap.read_json(artifact / "manifest.json"))
    local.reg = annual.installation(local.governance, result, local.catalog)["registry"]
    catalog = local.catalog
    catalog["accepted"]["source"]["acs"] = manifest["artifact_id"]
    monkeypatch.setattr(ACSGovernance, "load_production", lambda *a: local.governance)
    monkeypatch.setattr(ACSGovernance, "production_snapshot", lambda self: {"commit": "a" * 40})
    monkeypatch.setattr(ACSGovernance, "current_commit", lambda *a: "a" * 40)
    monkeypatch.setattr(acs_hosted, "GitHubCatalogCAS", lambda *a: SimpleNamespace(read=lambda: (catalog, None)))
    monkeypatch.setattr(github_release, "GitHubReleaseArtifactResolver", lambda *a: local)
    monkeypatch.setattr(acs_hosted, "GitHubPinStore", lambda *a: FilePinStore(tmp_path))
    monkeypatch.setattr(acs_monthly, "discover_vintages", lambda source: [2025])
    policy = annual.bootstrap.read_json(Path("config/monthly_refresh_policy.json"))
    options = SimpleNamespace(source_id=ONE, cycle_id="monthly_cycle__annual", workspace=tmp_path,
                              mode="normal", branch="main")
    def run():
        return acs_hosted.reuse_governed(options, SimpleNamespace(repository="fixture", token="fixture"),
                                         SimpleNamespace(put=lambda record: None), policy)
    observed = run()
    assert observed["source_change_detected"]
    options.mode = "resume"
    assert run() == observed
    ids = {s: (s, local.governance.current_state(s)["inventory"]["parents"][-1]["artifact_id"])
           for s in (ONE, FIVE)}
    assert ids[ONE][1] == observed["candidate_artifact_id"]
    assert acs_family_resolution.current_parents(ids, catalog, local.governance) == monthly_inputs(local)["parents"]


def test_manual_review_registration_recovery_and_fences(prepared, tmp_path, monkeypatch):
    """Exercise the runner against memory-only authority, catalog and release transports."""
    from types import SimpleNamespace
    from core.source_artifacts.catalog import record_key
    from jobs.monthly_refresh import acs_annual_publication as hosted

    local, staged, expected = prepared
    # The runner uses the process checkout. Resolve this fixture's Git history there.
    resolve = backfill._acquisition_plan
    monkeypatch.setattr(backfill, "_acquisition_plan", lambda root, *args: resolve(staged["root"], *args))
    remote = Release()
    for index, item in enumerate(local.records.values(), start=100):
        remote.catalog["immutable_records"].append(dict(item, remote_repository=remote.repository,
            release_id=index, asset_id=index, asset_filename=f"{index}.tar", release_tag=f"source-artifact/fixture/{index}",
            publication_receipt_id=f"receipt-{index}"))
    remote.catalog["immutable_records"].sort(key=record_key)
    baseline = deepcopy(remote.catalog)
    main = ["a" * 40]
    monkeypatch.setenv("GITHUB_TOKEN", "fixture")
    monkeypatch.setattr(hosted, "GitHubAPI", lambda *a, **kw: remote)
    monkeypatch.setattr(hosted, "GitHubReleaseArtifactResolver", lambda *a: local)
    monkeypatch.setattr(ACSGovernance, "load_production", lambda *a: local.governance)
    monkeypatch.setattr(ACSGovernance, "current_commit", lambda *a: main[0])
    monkeypatch.setattr(ACSGovernance, "require_destination", lambda *a: None)
    monkeypatch.setattr(hosted, "read_at_commit", lambda api, path, tip:
                        (deepcopy(baseline if tip == "a" * 40 else remote.catalog), tip))
    monkeypatch.setattr(hosted.pub, "_remote_code", lambda *a: None)
    monkeypatch.setattr(hosted.pub, "_owner_decision", lambda *a, **kw: {"fixture": True})
    def write(**kwargs):
        assert kwargs["expected_sha"] == "a" * 40
        remote.catalog = kwargs["value"]
        main[0] = "b" * 40
        raise RuntimeError("registration response lost")
    monkeypatch.setattr("jobs.monthly_refresh.acs_authoritative_write.write_current", write)
    args = SimpleNamespace(action="prepare", reviewer="owner", product=ONE, vintage=2025,
                           evidence=staged["evidence"], workspace=tmp_path / "prepare",
                           journal=tmp_path / "journal", request=tmp_path / "review",
                           locator=tmp_path / "locator")
    review = hosted.run(args)
    assert review["candidate"] == expected
    assert not remote.writes
    write_canonical_json(args.request, review)
    write_canonical_json(args.locator, {"reviewed_commit": "c" * 40})
    args.action = "publish"
    args.workspace = tmp_path / "publish"
    with pytest.raises(RuntimeError, match="registration response lost"):
        hosted.run(args)
    mutations = list(remote.writes)
    args.workspace = tmp_path / "retry"
    delta = hosted.run(args)
    assert delta["expected_main"] == main[0]
    assert delta["registry"]["current_state"][ONE] == expected["state"]["state_id"]
    assert delta["registry"]["current_state"][FIVE] == local.reg["current_state"][FIVE]
    assert delta["expected_registry_sha256"] == sha256_json(local.reg)
    assert remote.catalog["accepted"] == baseline["accepted"]
    args.action = "verify"
    args.workspace = tmp_path / "verify"
    assert hosted.run(args) == delta
    remote.catalog["accepted"]["source"]["acs"] = "drift"
    args.workspace = tmp_path / "conflict"
    with pytest.raises(ValueError, match="pointer movement"):
        hosted.run(args)
    assert remote.writes == mutations
