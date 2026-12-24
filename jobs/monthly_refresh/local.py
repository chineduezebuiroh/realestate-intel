"""Explicit post-serving stage. No provider discovery or catalog mutation."""
import json
import re
from pathlib import Path

from core.source_artifacts.github_release import GitHubCatalogCAS, GitHubReleaseArtifactResolver
from regime.local_acs5_cycle import resolve_cycle

KIND = "local_acs5_supplement"
INITIAL_ID = "local_acs5_supplement__2b89e1105f8be1f7b9cf262366de5efd05abbb5e55a588e58559d78b3e29a343"
INITIAL_SHA = "d5b456e26f4ee285995b482557acdb825e69018ce5f88f343ba0250ab4e072ce"


def record(catalog, kind, oid):
    matches = [r for r in catalog["immutable_records"]
               if r["object_type"] == kind and r["object_id"] == oid]
    if not oid or len(matches) != 1:
        raise ValueError(f"missing or ambiguous {kind}")
    return matches[0]


def check_annual_root(catalog, annual_id, inventory):
    history = inventory.get("authorizations", [])
    root = history[0]["predecessor_id"] if history else annual_id
    if root != INITIAL_ID or record(catalog, KIND, root)["package_sha256"] != INITIAL_SHA:
        raise ValueError("accepted Local predecessor mismatch")


def cycle_month(catalog, cycle, canonical):
    accepted = catalog["accepted"]
    market = record(catalog, "canonical_market", canonical)
    source_set = record(catalog, "source_set", accepted["source_set"])
    parts = cycle.split("__")
    if (canonical != accepted["canonical_market"]
            or market["metadata"]["source_set_id"] != source_set["object_id"]
            or source_set["metadata"]["cycle_id"] != cycle
            or not re.fullmatch(r"monthly_cycle__[0-9]{4}-(0[1-9]|1[0-2])__[0-9a-f]{16}", cycle)):
        raise ValueError("accepted canonical cycle mismatch")
    return parts[1]


def monthly(*, catalog, resolver, cycle, serving_id, workspace):
    """Resolve, independently assemble and verify during scoring, then persist provenance."""
    from regime.local_production import _execute, APPROVED_CONFIG_ID

    accepted = catalog["accepted"]
    annual_id = accepted.get(KIND)
    if not annual_id:
        raise ValueError("accepted Local package mismatch")
    if not serving_id or serving_id != accepted.get("serving_market"):
        raise ValueError("accepted serving identity mismatch")
    serving_dir = Path(resolver.resolve(record(catalog, "serving_market", serving_id)["logical_artifact_uri"]))
    serving = json.loads((serving_dir / "serving-market.json").read_text())
    month = cycle_month(catalog, cycle, serving["canonical_market_artifact_id"])
    if serving["validation"].get("cycle_id") != cycle:
        raise ValueError("serving cycle mismatch")
    inputs = workspace / "inputs"
    receipt = resolve_cycle(catalog=catalog, resolver=resolver, target_month=month,
                            expected_serving_id=serving_id, output=inputs)
    annual = inputs / "annual"
    inventory = json.loads((annual / "inventory.json").read_text())
    check_annual_root(catalog, annual_id, inventory)
    binding = json.loads((inputs / "binding.json").read_text())
    return _execute(
        resolution=receipt, input_binding_path=inputs / "binding.json",
        db_path=serving_dir / "market_serving.duckdb", db_sha256=serving["database_sha256"],
        inventory_path=annual / "inventory.json", inventory_id=binding["inventory_id"],
        mapping_path=annual / "mapping.json", mapping_sha256=binding["mapping_sha256"],
        evidence_path=annual / "evidence.zip", evidence_sha256=binding["evidence_sha256"],
        acceptance_path=annual / "acceptance.json", acceptance_sha256=binding["acceptance_sha256"],
        acceptance_id=binding["acceptance_identity"], expected_config_id=APPROVED_CONFIG_ID,
        reporting_month=month, run_id="local_production_" + receipt["resolution_id"],
        artifact_root=workspace / "runs")


def run(*, api, branch, cycle, serving_id, workspace, authorization):
    prefix = f"EXECUTE_LOCAL/{api.repository}/{branch}/{cycle}/{serving_id}/"
    if not authorization or not authorization.startswith(prefix):
        raise ValueError("exact Local execution authorization required")
    catalog, _ = GitHubCatalogCAS(api, "config/artifact_catalog.json", branch).read()
    if authorization != prefix + (catalog["accepted"].get(KIND) or ""):
        raise ValueError("exact Local execution authorization required")
    workspace.mkdir(parents=True, exist_ok=False)
    resolver = GitHubReleaseArtifactResolver(catalog, api, workspace / "transport")
    return monthly(catalog=catalog, resolver=resolver, cycle=cycle,
                   serving_id=serving_id, workspace=workspace)
