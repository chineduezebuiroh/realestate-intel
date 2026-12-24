import json

import duckdb
import pytest

from core.source_artifacts.catalog import empty_catalog
from core.source_artifacts.fixture_remote import CatalogPackageResolver
from core.source_artifacts.hashing import sha256_file
from scripts import accept_local_monthly_offline as gate


def test_collision_and_frozen_boundary(tmp_path):
    stage = tmp_path / "stage"
    stage.mkdir()
    args = dict(stage_dir=stage, db=tmp_path/"db"/"market_serving.duckdb",
                production=tmp_path/"control")
    with pytest.raises(FileExistsError):
        gate.accept(**args, output=stage)
    with pytest.raises(ValueError, match="overlaps"):
        gate.accept(**args, output=stage/"new")
    assert not list(stage.iterdir())
    link = tmp_path/"link"
    link.symlink_to(tmp_path/"missing")
    with pytest.raises(FileExistsError):
        gate.accept(**args, output=link)


def test_fixture_envelope_preserves_database_and_catalog(tmp_path, monkeypatch):
    db = tmp_path/"market_serving.duckdb"
    with duckdb.connect(str(db)) as con:
        con.execute("create table fact_timeseries as select 1 as value")
    digest = sha256_file(db)
    data = json.loads(gate.CATALOG.read_text())
    legacy = gate.local.record(data, "serving_market", gate.LEGACY)
    legacy["metadata"]["database_sha256"] = digest
    catalog_path = tmp_path/"history.json"
    catalog_path.write_text(json.dumps(data))
    monkeypatch.setattr(gate, "CATALOG", catalog_path)
    monkeypatch.setattr(gate, "R3_SHA", digest)
    before = gate.snapshot((db, catalog_path))
    packages, receipts = {1: tmp_path/"reserved"}, {}
    catalog, sid = gate.serving_fixture(empty_catalog(), packages, receipts, db, tmp_path, "fixture")
    assert sid != gate.LEGACY and catalog["accepted"]["serving_market"] == sid
    resolver = CatalogPackageResolver(catalog, packages, receipts, tmp_path/"cache")
    directory = resolver.resolve("artifact://serving_market/" + sid)
    validation = json.loads((directory/"serving-market.json").read_text())["validation"]
    assert validation["offline_fixture_only"] and validation["cycle_id"] == gate.CYCLE
    assert validation["reporting_month"] == "2026-08"
    assert sha256_file(directory/db.name) == digest
    assert gate.snapshot((db, catalog_path)) == before
    packages[2].write_bytes(b"corrupt")
    from core.source_artifacts.publication import PublicationError
    with pytest.raises(PublicationError, match="package hash"):
        resolver.resolve("artifact://serving_market/" + sid)
