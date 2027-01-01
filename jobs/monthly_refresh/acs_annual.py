"""One independently approved, append-only annual ACS physical transition."""
from copy import deepcopy
from pathlib import Path
import re
import tempfile

from core.source_artifacts.hashing import sha256_file, sha256_json
from core.source_artifacts.models import CANONICAL_COLUMNS, CANONICAL_KEY, CONTRACT_VERSION
from core.source_artifacts.package import build_publication_package
from jobs.monthly_refresh import acs_history as history
from jobs.monthly_refresh import acs_history_bootstrap as bootstrap
from jobs.monthly_refresh.acs_family_resolution import _identity, _parent
from jobs.monthly_refresh.acs_history_family import resolve_inputs
from jobs.monthly_refresh.acs_scope import SCOPE_VERSION, identify
from sources.census_acs.artifact import PRODUCTS, VARIABLES, geography_plan
from sources.census_acs.historical import validate_evidence


def current_parent(source, governance, catalog):
    state = governance.current_state(source)
    if state is None:
        raise ValueError("missing installed historical state")
    matches = [r for r in catalog["immutable_records"]
               if r.get("metadata", {}).get("provider_release_id") == state["state_id"]]
    if len(matches) != 1:
        raise ValueError("missing or ambiguous historical catalog binding")
    record = matches[0]
    return {**_identity(record, source), "data_sha256": record["metadata"]["data_sha256"]}


def acquisition(catalog, source, vintage):
    matches = [r for r in catalog["immutable_records"]
               if r.get("metadata", {}).get("provider_release_id") == f"{PRODUCTS[source]}:{vintage}"
               and r["metadata"]["source_id"] == source]
    if len(matches) != 1:
        raise ValueError("require exactly one published acquisition")
    record = matches[0]
    return {**_identity(record, source), "vintage": vintage,
            "data_sha256": record["metadata"]["data_sha256"]}


def propose_scope(governance, catalog, source, vintage, evidence, reviewer, root=Path(".")):
    """Return an inert proposal. Its exact identity must subsequently exist on main."""
    if source not in PRODUCTS or type(vintage) is not int or not reviewer.strip():
        raise ValueError("explicit product, integer vintage and reviewer required")
    prior = governance.current_state(source)
    if not prior:
        raise ValueError("annual succession requires installed history")
    scope = history.verify_inventory(prior["inventory"], governance, root)
    if vintage != scope["historical_range"][1] + 1:
        raise ValueError("only the next annual vintage may be appended")
    digest = sha256_file(evidence)
    raw = bootstrap.read_json(evidence)
    capture = raw.get(str(vintage), raw)
    plan, excluded = geography_plan(root / "config/geo_manifest.generated.csv")
    validate_evidence(capture, source_id=source, vintage=vintage, plan=plan, excluded=excluded)
    variables = capture["variables"]
    if set(variables) != set(VARIABLES):
        raise ValueError("variable scope changed")
    for key, metric in VARIABLES.items():
        pattern = {"pop_total": "total population",
                   "median_household_income": rf"median household income( in the past 12 months \(in {vintage} inflation-adjusted dollars\))?"}
        if not re.fullmatch(pattern[metric], variables[key]["concept"], re.IGNORECASE):
            raise ValueError("provider concept changed")
    link = {"prior_state_id": prior["state_id"], "reviewer": reviewer,
            "parent": acquisition(catalog, source, vintage), "evidence_sha256": digest}
    return _extend(scope, link)


def _extend(scope, link):
    scope = deepcopy(scope)
    scope["historical_range"][1] += 1
    scope["expected_available_vintages"].append(scope["historical_range"][1])
    scope["annual_successor"] = link
    return identify(SCOPE_VERSION, scope, "authority_id")


class _UpdateView:
    """Only the local UPDATE sees the staged scope. No publication credentials."""
    def __init__(self, governance, proposed, root):
        self.namespace = governance.namespace
        self.current_state = governance.current_state
        self.require_production = governance.require_production
        self._authority = governance._stored_scope(proposed["source_id"], proposed["authority_id"], root)
        if self._authority != proposed:
            raise ValueError("successor scope lacks exact independent approval")

    def scope(self, source, authority_id, root):
        if (source, authority_id) != (self._authority["source_id"], self._authority["authority_id"]):
            raise ValueError("wrong successor authority")
        return deepcopy(self._authority)


def prepare(*, governance, catalog, resolver, source, vintage, reviewer, evidence, workspace,
            root=Path(".")):
    proposed = propose_scope(governance, catalog, source, vintage, evidence, reviewer, root)
    view = _UpdateView(governance, proposed, root)
    previous = current_parent(source, governance, catalog)
    inputs = resolve_inputs(parents=[previous], resolver=resolver, catalog=catalog,
                            governance=governance, repository_root=root)
    paths, records = inputs["paths"], inputs["records"]
    if len(records) != len(catalog["immutable_records"]):
        raise ValueError("duplicate catalog identities")
    old_path = paths[previous["artifact_id"]]
    with tempfile.TemporaryDirectory() as td:
        if build_publication_package(old_path, Path(td) / "old.tar")["package_sha256"] != previous["package_sha256"]:
            raise ValueError("predecessor package mismatch")
    verification = dict(paths=paths, records=records, repository_root=root)
    _, _, old = history.verify_state(old_path, governance=governance, **verification)
    if old != governance.current_state(source):
        raise ValueError("stale predecessor")
    parent = proposed["annual_successor"]["parent"]
    aid = parent["artifact_id"]
    path = paths[aid] = resolver.resolve(f"artifact://source/{source}/{aid}")
    frame, manifest, _ = _parent(records[aid], path, source)
    schema = "sha256:" + sha256_json({"columns": CANONICAL_COLUMNS, "key": CANONICAL_KEY,
                                      "parquet": "pyarrow-zstd"})
    if (manifest["artifact_contract_version"] != CONTRACT_VERSION
            or manifest["canonical_schema_identity"] != schema
            or manifest["raw_source_lineage"]["physical_source_id"] != source
            or manifest["config_hashes"] != proposed["config_hashes"]
            or manifest["source_type"] != "government_survey"
            or manifest["provider"] != {"name": "U.S. Census Bureau", "distribution_channel": "census_data_api"}
            or manifest["raw_source_lineage"]["schema_version"] != "census_acs_candidate_evidence_v1"):
        raise ValueError("acquisition contract drift")
    spec = {"evidence": {f"{source}:{vintage}": evidence}}
    checked = bootstrap._provider(spec, parent, frame, manifest, root)
    if checked["provider_evidence_file_sha256"] != proposed["annual_successor"]["evidence_sha256"]:
        raise ValueError("provider evidence changed")
    value = history.inventory(authority=proposed, parents=old["inventory"]["parents"] + [parent])
    output = workspace / "artifact"
    created = bootstrap._created_at({"artifact_created_at": manifest["artifact_created_at"]})
    result = history.materialize_current(mode="UPDATE", governance=view, value=value,
                                         output=output, artifact_created_at=created, **verification)
    _, _, state = history.verify_state(output, governance=view, **verification)
    if state != result["state"] or state["inventory"] != value:
        raise ValueError("candidate reconstruction mismatch")
    package = build_publication_package(output, workspace / "candidate.tar")
    return {"artifact_id": result["manifest"]["artifact_id"],
            "artifact_content_hash": result["manifest"]["artifact_content_hash"],
            "state": state, "package_sha256": package["package_sha256"]}


def installation(governance, candidate, catalog, root=Path(".")):
    """Produce a full expected-old replacement, never write it to the registry."""
    registry = deepcopy(governance._registry)
    state = candidate["state"]
    inv = state["inventory"]
    source = inv["source_id"]
    scope = governance._stored_scope(source, inv["authority_id"], root)
    prior = governance.current_state(source)
    link = scope["annual_successor"]
    previous = history.verify_inventory(prior["inventory"], governance, root)
    if (link["prior_state_id"] != prior["state_id"]
            or scope != _extend(previous, link)
            or link["parent"] != acquisition(catalog, source, previous["historical_range"][1] + 1)
            or inv != history.inventory(authority=scope, parents=prior["inventory"]["parents"] + [link["parent"]])
            or state["state_id"] in registry["states"]):
        raise ValueError("stale installation or historical replacement")
    history.check_identity(history.STATE_VERSION, state, "state_id")
    matches = [r for r in catalog["immutable_records"]
               if r.get("metadata", {}).get("provider_release_id") == state["state_id"]]
    if len(matches) != 1 or any(_identity(matches[0], source)[k] != candidate[k]
                                for k in ("artifact_id", "artifact_content_hash", "package_sha256")):
        raise ValueError("verified registration required")
    expected = sha256_json(registry)
    registry["states"][state["state_id"]] = state
    registry["current_scope"][source] = inv["authority_id"]
    registry["current_state"][source] = state["state_id"]
    return {"expected_registry_sha256": expected, "expected_catalog_sha256": sha256_json(catalog),
            "expected_scope": prior["inventory"]["authority_id"], "expected_state": prior["state_id"],
            "registry": registry, "proposed_registry_sha256": sha256_json(registry)}
