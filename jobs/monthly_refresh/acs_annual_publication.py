"""Manual annual physical publication. No registry write or downstream activation."""
import argparse
from copy import deepcopy
import fcntl
import hashlib
import os
from pathlib import Path
import tempfile
from urllib.parse import quote
from uuid import uuid4

from core.source_artifacts.catalog import add_record
from core.source_artifacts.github_release import GitHubAPI, GitHubCatalogCAS, GitHubReleaseArtifactResolver
from core.source_artifacts.hashing import sha256_json
from jobs.monthly_refresh import acs_annual as annual
from jobs.monthly_refresh import acs_history_bootstrap_publication as pub
from jobs.monthly_refresh.acs_authoritative_write import CurrentCatalog, read_at_commit
from jobs.monthly_refresh.acs_scope import ACSGovernance, identify

VERSION = "acs_annual_publication_request_v1"
ACK = ["One immutable historical package and catalog registration only.",
       "No installation, acceptance, downstream publication or activation."]


def request(candidate, governance, base, catalog, blob, journal, root):
    if any(r["object_id"] == candidate["artifact_id"]
           or r.get("metadata", {}).get("provider_release_id") == candidate["state"]["state_id"]
           for r in catalog["immutable_records"]):
        raise ValueError("already registered: recover with the original request")
    return identify(VERSION, dict(schema_version=VERSION, candidate=candidate,
                    registry_sha256=sha256_json(governance._registry), base_commit=base,
                    catalog_sha256=sha256_json(catalog), catalog_blob=blob,
                    journal_sha256=pub._path_hash(journal), code_blobs=pub.code_blobs(root),
                    acknowledgements=ACK), "request_id")


def _select(api, tag, journal):
    repo = pub.provenance._get(api, "")
    if repo["full_name"] != pub.REPOSITORY or repo["permissions"].get("push") is not True:
        raise ValueError("complete draft access required")
    releases, _ = pub.provenance._pages(api, "/releases", repo["id"])
    matches = [r for r in releases if r["tag_name"] == tag]
    if len(matches) > 1:
        _pin(journal, "conflict", [r["id"] for r in matches])
    if (journal / "conflict").exists():
        raise ValueError("ambiguous release")
    public, _ = api.request("GET", "/releases/tags/" + quote(tag, safe=""), expected=(200, 404))
    if public and (not matches or matches[0]["id"] != public["id"]):
        raise ValueError("release listing contradicts tag lookup")
    selected = matches[0] if matches else None
    if selected:
        if not (journal / "intent").exists() or pub.read(journal / "intent") != tag:
            raise ValueError("unexpected remote without reviewed create intent")
        if not selected["draft"] and not public:
            raise ValueError("published release is absent by tag")
        assets = selected["assets"]
        if len(assets) > 1 or (not selected["draft"] and not assets):
            raise ValueError("invalid release assets")
        _pin(journal, "release", selected["id"])
        if assets:
            _pin(journal, "asset", assets[0]["id"])
        elif (journal / "asset").exists():
            raise ValueError("known asset disappeared")
    elif (journal / "release").exists() or (journal / "intent").exists():
        raise ValueError("uncertain or missing release, reconcile before retry")
    return selected


def _pin(journal, name, value):
    path = journal / name
    if not path.exists():
        pub._save(path, value)
    if pub.read(path) != value:
        raise ValueError("annual publication journal conflict")


def _publish(api, candidate, metadata, payload, journal, fence):
    if hashlib.sha256(payload).hexdigest() != candidate["package_sha256"]:
        raise ValueError("package bytes changed")
    publisher = pub.BootstrapPublisher(api)
    tag, _ = publisher._identity(metadata)
    uri = metadata["logical_artifact_uri"]
    fence()
    publisher.select(tag, _select(api, tag, journal))
    _pin(journal, "intent", tag)
    publisher.prepare(uri, payload, metadata)
    item = publisher.pending[uri]
    _pin(journal, "release", item["release_id"])
    fence()
    publisher.upload(uri)
    _pin(journal, "asset", item["asset"]["id"])
    publisher.verify(uri)
    fence()
    receipt = publisher.finalize(uri)
    with tempfile.TemporaryDirectory() as td:
        pub.verify_remote(api, receipt, metadata, candidate, Path(td))
    pub._save(journal / "receipt", receipt)
    return receipt


def _transition(base, blob, record, receipt):
    updated = deepcopy(add_record(base, record, receipt))
    updated["compare_and_swap"]["expected_git_blob_sha"] = blob
    return updated


def run(args):
    root = Path.cwd()
    token = os.environ["GITHUB_TOKEN"]
    governance = ACSGovernance.load_production(pub.REPOSITORY, token)
    api = GitHubAPI(pub.REPOSITORY, token, read_only=args.action != "publish")
    tip = governance.current_commit(api.repository)
    review = pub.read(args.request) if args.action in ("publish", "verify") else None
    base = review["base_commit"] if review else tip
    catalog, blob = read_at_commit(api, pub.CATALOG, base)
    scope = dict(source=args.product, vintage=args.vintage, reviewer=args.reviewer, evidence=args.evidence)
    if args.action == "scope":
        return annual.propose_scope(governance, catalog, **scope)
    workspace = args.workspace
    workspace.mkdir(parents=True, exist_ok=False)
    resolver = GitHubReleaseArtifactResolver(catalog, api, workspace / "parents")
    candidate = annual.prepare(governance=governance, catalog=catalog, resolver=resolver,
                               workspace=workspace, **scope)
    journal = args.journal
    expected = request(candidate, governance, base, catalog, blob, journal, root)
    if args.action == "prepare":
        pub._remote_code(api, tip, expected["code_blobs"])
        return expected
    if expected != review:
        raise ValueError("current candidate, governance or reviewed request changed")
    locator = pub.read(args.locator)
    metadata = pub._metadata(workspace / "artifact", candidate, locator["reviewed_commit"])
    journal.mkdir(parents=True, exist_ok=True)
    with (journal / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _pin(journal, "request", review["request_id"])

        def fence(allowed=None):
            audit = pub._owner_decision(review, locator, token, root,
                request_path=f'config/acs_annual_reviews/{review["request_id"]}.json',
                decision_schema="acs_annual_publication_decision_v1",
                audit_schema="acs_annual_publication_audit_v1", acknowledgements=ACK)
            pub._save(journal / ("audit-" + uuid4().hex), audit)
            main = governance.current_commit(api.repository)
            pub._remote_code(api, main, review["code_blobs"])
            current, oid = read_at_commit(api, pub.CATALOG, main)
            if (current, oid) != (catalog, blob) and current != allowed:
                raise ValueError("unexpected catalog or pointer movement")
            return main, current

        if (journal / "receipt").exists():
            receipt = pub.read(journal / "receipt")
        elif args.action == "publish":
            receipt = _publish(api, candidate, metadata, (workspace / "candidate.tar").read_bytes(),
                               journal, fence)
        else:
            raise ValueError("verification requires retained receipt")
        selected = _select(api, receipt["release_tag"], journal)
        if not selected or selected["id"] != receipt["release_id"]:
            raise ValueError("receipt and release disagree")
        with tempfile.TemporaryDirectory() as td:
            record = pub.verify_remote(api, receipt, metadata, candidate, Path(td))
        updated = _transition(catalog, blob, record, receipt)
        _, current = fence(updated)
        if current == catalog and args.action == "publish":
            class ExactCatalog(GitHubCatalogCAS):
                def read(self):
                    result = super().read()
                    if result != (catalog, blob):
                        raise ValueError("catalog drift before registration")
                    return result

            CurrentCatalog(ExactCatalog(api, pub.CATALOG, "main"), governance).add(record, receipt)
        with tempfile.TemporaryDirectory() as td:
            pub.verify_remote(api, receipt, metadata, candidate, Path(td))
        main, current = fence(updated)
        if current != updated:
            raise ValueError("registration not durable")
        return {"expected_main": main, **annual.installation(governance, candidate, current)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["scope", "prepare", "publish", "verify"])
    parser.add_argument("--product", choices=annual.PRODUCTS, required=True)
    parser.add_argument("--vintage", type=int, required=True)
    parser.add_argument("--reviewer", required=True)
    for name in ("evidence", "workspace", "journal", "request", "locator", "output"):
        parser.add_argument("--" + name, type=Path, required=name in ("evidence", "output"))
    args = parser.parse_args()
    if args.action != "scope" and not (args.workspace and args.journal):
        parser.error("workspace and journal required")
    if args.action in ("publish", "verify") and not (args.request and args.locator):
        parser.error("request and owner locator required")
    if args.output.exists():
        parser.error("use a fresh output path")
    pub._save(args.output, run(args))


if __name__ == "__main__":
    main()
