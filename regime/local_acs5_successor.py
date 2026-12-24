"""Annual Local ACS5 succession with injected transport and explicit publication."""
import json
import os
import tempfile
from pathlib import Path

from core.source_artifacts.hashing import sha256_file, sha256_json
from core.source_artifacts.object_package import build_object_package
from core.source_artifacts.package import build_publication_package
from sources.census_acs.local_zcta import MAPPING_VERSION, build_supplement
from sources.census_acs.local_zcta_batch import (
    make_plan, plan_governed_local_cycle, receipt_observations, request_batch,
)

KIND = "local_acs5_supplement"
MANIFEST = "local-acs5-supplement.json"
V2 = "local_acs5_supplement_inventory_v2"


def authorize(*, predecessor, target_month, approval, provider, previous_mappings):
    """Recompute this document before I/O and compare to an independently approved ID."""
    year = predecessor["artifacts"][-1]["vintage"] + 1
    plan = plan_governed_local_cycle(
        target_month=target_month, active_inventory_id=predecessor["inventory_id"],
        active_vintage=year-1, proposed_vintage=year, approval=approval, provider=provider)
    if year < 2025 or approval["acceptance_identity"] != predecessor["acceptance_identity"]:
        raise ValueError("incompatible predecessor acceptance")
    digest = sha256_json(provider)
    rows = approval["mappings"]
    if not plan["candidate_acquisition"]:
        raise ValueError("provider evidence required")
    # Only an explicitly reviewed continuation of the same 2020-basis proxy
    # fits the frozen analytical policy. Require coverage even for missing cells.
    prior = {m["zip_geo_id"]: m for m in previous_mappings if m["acs_vintage"] == year-1}
    if set(prior) != {m["zip_geo_id"] for m in rows}:
        raise ValueError("mapping scope differs from predecessor")
    for row in rows:
        old = prior[row["zip_geo_id"]]
        required = dict(zip5=old["zip5"], zcta=old["zip5"], geography_vintage=2020,
                        zcta_geo_id=old["zcta_geo_id"], mapping_version=MAPPING_VERSION,
                        request_state="", evidence_sha256=digest,
                        continuity_status="reviewed_same_2020_basis",
                        mapping_method="same_code_experimental_proxy")
        if (any(row.get(k) != v for k, v in required.items())
                or set(row) != set(required) | {"zip_geo_id", "acs_vintage", "reviewer",
                    "reviewer_disposition", "acceptance_identity", "boundary_equivalence"}):
            raise ValueError("incompatible reviewed mapping")
    if any(not isinstance(r.get("reviewer"), str) or not r["reviewer"].strip() for r in [approval, *rows]):
        raise ValueError("named mapping and acquisition reviewers required")
    batches = make_plan(rows, mode="multi")
    body = dict(schema_version="local_acs5_acquisition_v1", predecessor_id=predecessor["aggregate_id"],
                plan=plan, provider=provider, approval=approval, batches=batches)
    return {**body, "authorization_id": sha256_json(body)}


def additions(inventory):
    return [row for auth in inventory.get("authorizations", [])
            for row in auth["approval"]["mappings"]]


def verify_history(root, inventory, receipts):
    """Replay every authorization and reconstruct each predecessor inventory ID."""
    from regime.local_production import GEO_MANIFEST, validate_geography
    import pandas as pd

    auths = inventory.get("authorizations", [])
    if not auths:
        if inventory.get("schema_version") == V2:
            raise ValueError("missing annual authorizations")
        return {}
    if inventory["schema_version"] != V2 or sha256_file(root/"mapping.json") != inventory["mapping_sha256"]:
        raise ValueError("invalid successor inventory")
    mappings = json.loads((root/"mapping.json").read_text())
    acceptance = json.loads((root/"acceptance.json").read_text())
    validate_geography(acceptance, pd.read_csv(GEO_MANIFEST, dtype=str).fillna(""), mappings)
    if acceptance["acceptance_identity"] != inventory["acceptance_identity"]:
        raise ValueError("wrong historical acceptance")
    contexts = {}
    history_count = len(inventory["artifacts"]) - len(auths)
    if [item["vintage"] for item in inventory["artifacts"][:history_count]] != list(range(2011, 2025)):
        raise ValueError("incomplete historical inventory")
    for index, auth in enumerate(auths):
        year = 2025 + index
        previous = {k:v for k,v in inventory.items() if k not in ("inventory_id", "authorizations")}
        previous["artifacts"] = inventory["artifacts"][:history_count+index]
        previous["receipt_sha256s"] = sorted(r["receipt_sha256"] for r in receipts if r["batch"]["vintage"] < year)
        if index:
            previous["authorizations"] = auths[:index]
        else:
            previous["schema_version"] = "local_acs5_supplement_inventory_v1"
        parent = dict(previous, inventory_id=sha256_json(previous), aggregate_id=auth["predecessor_id"])
        expected = authorize(predecessor=parent, target_month=auth["plan"]["target_month"],
                             approval=auth["approval"], provider=auth["provider"], previous_mappings=mappings)
        actual = [r["batch"] for r in receipts if r["batch"]["vintage"] == year]
        if (expected != auth or sorted(actual, key=lambda b:b["batch_id"]) !=
                sorted(auth["batches"]["batches"], key=lambda b:b["batch_id"])
                or inventory["artifacts"][history_count+index]["vintage"] != year):
            raise ValueError("annual authorization or receipt scope mismatch")
        mappings.extend(auth["approval"]["mappings"])
        contexts[year] = (auth["approval"]["approval_id"], sha256_json(auth["provider"]))
    return contexts


def resolved_package(record, resolver):
    """Also verify unpacked resolvers, which may lack transport checks."""
    from core.source_artifacts.local_acs5_supplement import validate_aggregate
    path = Path(resolver.resolve(record["logical_artifact_uri"]))
    aggregate = validate_aggregate(json.loads((path/MANIFEST).read_text()))
    with tempfile.TemporaryDirectory() as tmp:
        packed = build_object_package({n:path/n for n in (MANIFEST, "evidence.tar")}, Path(tmp)/"annual.tar")
    if (record["logical_artifact_uri"] != "artifact://"+KIND+"/"+record["object_id"]
            or aggregate["aggregate_id"] != record["object_id"]
            or sha256_json(aggregate) != record["artifact_content_hash"]
            or packed["package_sha256"] != record["package_sha256"]
            or packed["member_hashes"] != record["metadata"]["member_hashes"]
            or aggregate["inventory_id"] != record["metadata"]["inventory_id"]):
        raise ValueError("annual catalog package mismatch")
    return aggregate, path


def acquire(*, catalog, resolver, target_month, approval, provider, expected_authorization_id,
            session, credential, workspace):
    """Acquire only the delta. Retry with the same workspace and immutable receipts."""
    from regime.local_acs5_transport import materialize_annual_aggregate
    from regime.local_production import GEO_MANIFEST, validate_geography
    import pandas as pd

    record, = [r for r in catalog["immutable_records"] if r["object_type"] == KIND
               and r["object_id"] == catalog["accepted"][KIND]]
    from jobs.monthly_refresh import local
    old, directory = resolved_package(record, resolver)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)/"annual"
        materialize_annual_aggregate(aggregate=old, evidence_package=directory/"evidence.tar",
                                     catalog=catalog, resolver=resolver, output=root)
        inv = json.loads((root/"inventory.json").read_text())
        local.check_annual_root(catalog, old["aggregate_id"], inv)
        mappings = json.loads((root/"mapping.json").read_text())
        validate_geography(json.loads((root/"acceptance.json").read_text()),
                           pd.read_csv(GEO_MANIFEST, dtype=str).fillna(""), mappings)
        auth = authorize(predecessor=old, target_month=target_month, approval=approval,
                         provider=provider, previous_mappings=mappings+additions(inv))
        if auth["authorization_id"] != expected_authorization_id:
            raise ValueError("acquisition authorization mismatch")
        cache = Path(workspace)/expected_authorization_id
        expected = {b["batch_id"] + ".json" for b in auth["batches"]["batches"]}
        present = {p.name for p in cache.glob("*.json")}
        completed = any((cache/n).exists() for n in ("source.tar", "aggregate.tar"))
        if present - expected or (completed and present != expected):
            raise ValueError("missing or conflicting cached acquisition receipts")
        receipts = [request_batch(batch, session=session, credential=credential, receipt_dir=cache,
                                  authorization=auth, expected_authorization_id=expected_authorization_id)
                    for batch in auth["batches"]["batches"]]
        for receipt in receipts:
            name = receipt["batch"]["batch_id"]+".json"
            (root/"receipts"/name).write_bytes((cache/name).read_bytes())
        return _build(root, old, inv, auth, receipts, cache)


def _build(root, old, inv, auth, receipts, cache):
    from regime.local_acs5_input import verify_supplement_inventory
    from core.source_artifacts.local_acs5_supplement import SUCCESSOR, validate_aggregate
    year = auth["approval"]["vintage"]
    source = root/f"acs5-{year}"
    timestamp = max(r["retrieved_at"] for r in receipts)
    manifest = build_supplement(source, receipt_observations(receipts),
        mapping_sha256=auth["approval"]["approval_id"], evidence_sha256=sha256_json(auth["provider"]),
        retrieved_at=timestamp, artifact_created_at=timestamp)
    item = {k:manifest[k] for k in ("artifact_id", "artifact_content_hash", "data_sha256", "lineage_sha256")}
    item.update(vintage=year, manifest_sha256=sha256_file(source/"manifest.json"))
    inv.pop("inventory_id")
    inv.update(schema_version=V2, authorizations=inv.get("authorizations", [])+[auth],
               artifacts=inv["artifacts"]+[item],
               receipt_sha256s=sorted(inv["receipt_sha256s"]+[r["receipt_sha256"] for r in receipts]))
    inv["inventory_id"] = sha256_json(inv)
    (root/"inventory.json").write_text(json.dumps(inv, sort_keys=True, indent=2)+"\n")
    verify_supplement_inventory(root/"inventory.json", inv["inventory_id"], inv["mapping_sha256"])
    delta = build_publication_package(source, root/"source.tar")
    entry = {k:item[k] for k in ("vintage","artifact_id","artifact_content_hash","data_sha256")}
    entry["package_sha256"] = delta["package_sha256"]
    files = {n:root/n for n in ("inventory.json","mapping.json","acceptance.json","evidence.zip")}
    files.update({"receipt__"+p.name:p for p in (root/"receipts").glob("*.json")})
    evidence = build_object_package(files, root/"evidence.tar")
    body = {k:v for k,v in old.items() if k != "aggregate_id"}
    body.update(schema_version=SUCCESSOR, predecessor_id=old["aggregate_id"],
                authorization_id=auth["authorization_id"], inventory_id=inv["inventory_id"],
                inventory_sha256=sha256_file(root/"inventory.json"), artifacts=old["artifacts"]+[entry],
                evidence_package_sha256=evidence["package_sha256"], evidence_member_hashes=evidence["member_hashes"])
    aggregate = validate_aggregate(dict(body, aggregate_id=KIND+"__"+sha256_json(body)))
    (root/MANIFEST).write_text(json.dumps(aggregate, sort_keys=True, indent=2)+"\n")
    packed = build_object_package({n:root/n for n in (MANIFEST,"evidence.tar")}, root/"aggregate.tar")
    for name in ("source.tar","aggregate.tar"):
        path = cache/name
        if path.exists():
            if sha256_file(path) != sha256_file(root/name):
                raise ValueError("conflicting immutable candidate")
        else:
            with tempfile.NamedTemporaryFile(dir=cache) as out:
                out.write((root/name).read_bytes())
                out.flush()
                os.fsync(out.fileno())
                os.link(out.name, path)
    return dict(aggregate=aggregate, source=manifest, artifact_content_hash=sha256_json(aggregate), **packed)


def verify_transition(aggregate, inventory, catalog, resolver):
    """Check all links against registered packages without re-fetching source history."""
    if len(inventory["artifacts"]) != len(aggregate["artifacts"]):
        raise ValueError("annual artifact count mismatch")
    for item, entry in zip(inventory["artifacts"], aggregate["artifacts"]):
        if any(item[k] != entry[k] for k in ("vintage","artifact_id","artifact_content_hash","data_sha256")):
            raise ValueError("annual artifact identity mismatch")
    for auth in reversed(inventory.get("authorizations", [])):
        if (aggregate.get("predecessor_id") != auth["predecessor_id"]
                or aggregate.get("authorization_id") != auth["authorization_id"]):
            raise ValueError("aggregate authorization mismatch")
        record, = [r for r in catalog["immutable_records"] if r["object_type"] == KIND
                   and r["object_id"] == auth["predecessor_id"]]
        parent, _ = resolved_package(record, resolver)
        if (aggregate["artifacts"][:-1] != parent["artifacts"]
                or parent["inventory_id"] != auth["plan"]["active_inventory_id"]
                or any(aggregate["evidence_member_hashes"].get(n) != digest
                       for n,digest in parent["evidence_member_hashes"].items() if n != "inventory.json")):
            raise ValueError("historical evidence changed")
        aggregate = parent
    if "predecessor_id" in aggregate:
        raise ValueError("missing predecessor history")


def publish_candidate(*, candidate, directory, catalog, publisher, repository, git_sha,
                      published_at, asset_ids, expected_package_sha256):
    """Return verified publication evidence. No durable catalog writes."""
    from core.source_artifacts.object_package import publish_object
    aggregate = candidate["aggregate"]
    source = candidate["source"]
    if catalog["accepted"][KIND] != aggregate["predecessor_id"]:
        raise ValueError("stale publication predecessor")
    if (sha256_file(directory/"aggregate.tar") != expected_package_sha256
            or candidate["package_sha256"] != expected_package_sha256
            or sha256_file(directory/"source.tar") != aggregate["artifacts"][-1]["package_sha256"]):
        raise ValueError("candidate package conflict")
    meta = {k:source[k] for k in ("source_id","data_sha256","provider_release_id","observation_max")}
    members = candidate["member_hashes"]
    evidence = []
    for kind, oid, uri, tag, path, digest, metadata, hashes in (
        ("source", source["artifact_id"], source["artifact_uri"], "source-artifact/census_acs5/",
         directory/"source.tar", source["artifact_content_hash"], meta, {}),
        (KIND, aggregate["aggregate_id"], "artifact://"+KIND+"/"+aggregate["aggregate_id"],
         "local-acs5-supplement/", directory/"aggregate.tar", sha256_json(aggregate),
         {"inventory_id":aggregate["inventory_id"], "member_hashes":members}, members)):
        asset = asset_ids[kind]
        proposed, receipt, _ = publish_object(
            publisher=publisher, catalog=catalog, package=path, logical_uri=uri, object_id=oid,
            object_type=kind, artifact_content_hash=digest, member_hashes=hashes,
            object_metadata=metadata, remote_repository=repository, release_tag=tag+oid,
            release_id=asset, asset_id=asset, asset_filename=oid+".tar", publisher_git_sha=git_sha,
            published_at=published_at, contract_versions=[aggregate["schema_version"]])
        if receipt["package_sha256"] != sha256_file(path):
            raise ValueError("publication digest mismatch")
        record, = [r for r in proposed["immutable_records"] if r["logical_artifact_uri"] == uri]
        evidence.append((dict(record, publication_receipt_id=receipt["receipt_id"]), receipt))
    return evidence


def register_candidate(catalog, candidate, evidence):
    """Pure registration proposal. Persist only these two records using catalog CAS.add."""
    from core.source_artifacts.catalog import add_record
    from core.source_artifacts.local_acs5_supplement import verify_catalog_dependencies
    aggregate = candidate["aggregate"]
    if catalog["accepted"][KIND] != aggregate["predecessor_id"]:
        raise ValueError("stale registration predecessor")
    delta = aggregate["artifacts"][-1]
    expected = [("source", delta["artifact_id"], delta["package_sha256"], delta["artifact_content_hash"]),
                (KIND, aggregate["aggregate_id"], candidate["package_sha256"], sha256_json(aggregate))]
    actual = [(r["object_type"],r["object_id"],r["package_sha256"],r["artifact_content_hash"]) for r,_ in evidence]
    if (actual != expected or evidence[1][0]["metadata"] != {
            "inventory_id":aggregate["inventory_id"], "member_hashes":candidate["member_hashes"]}
            or evidence[1][1]["member_hashes"] != candidate["member_hashes"]):
        raise ValueError("publication evidence mismatch")
    for record, receipt in evidence:
        catalog = add_record(catalog, record, receipt)
    verify_catalog_dependencies(catalog, aggregate)
    return catalog
