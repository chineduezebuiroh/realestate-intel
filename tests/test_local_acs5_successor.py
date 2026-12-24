"""Bounded offline rehearsal using real source, catalog, serving and scoring contracts."""
import json
from types import SimpleNamespace

import pandas as pd
import duckdb
import pytest

from core.source_artifacts.fixture_remote import CatalogPackageResolver, OfflineArtifactPublisher
from core.source_artifacts.hashing import sha256_file, sha256_json
from core.source_artifacts.local_acs5_supplement import activate_verified
from core.source_artifacts.publication import PublicationError
from jobs.monthly_refresh import local
from regime.local_acs5_successor import (
    KIND, acquire, authorize, publish_candidate, register_candidate, resolved_package,
)
from regime.local_acs5_transport import stage
from scripts.accept_local_acs5_aggregate_offline import build_fixture
from scripts import accept_local_monthly_offline as monthly
from scripts.build_local_acs5_supplement import materialize_inventory
from sources.census_acs.artifact import VARIABLES
from sources.census_acs.local_zcta import EVIDENCE_SHA256, MAPPING_VERSION, native_id
from sources.census_acs.local_zcta_batch import make_plan, request_batch

ZIP = "20019_district_of_columbia_dc__zip"


class Fixture:
    def __init__(self):
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(url)
        head = ["NAME", *VARIABLES, "zip code tabulation area"]
        row = ["ZCTA 20019", "11000", "52000", "20019"]
        if "in" in params:
            head.append("state")
            row.append("11")
        return SimpleNamespace(status_code=200, json=lambda:[head,row])


def baseline(tmp):
    root = tmp/"historical"
    rows = [dict(zip_geo_id=ZIP, zip5="20019", zcta="20019", zcta_geo_id=native_id("20019", y),
                 geography_vintage=2010 if y<=2020 else 2020, acs_vintage=y,
                 request_state="11" if y<=2019 else "", mapping_version=MAPPING_VERSION,
                 mapping_method="same_code_experimental_proxy", boundary_equivalence="not_established",
                 evidence_sha256=EVIDENCE_SHA256) for y in range(2011,2025)]
    acceptance = dict(candidate_mappings=rows, relationship_review=[
        dict(zcta="20019", share_2010_land=1, share_2020_land=1, cross_state_2020=False)])
    aid = sha256_json(acceptance)
    reviewed = [dict(r, reviewer="fixture", reviewer_disposition="approved", acceptance_identity=aid) for r in rows]
    receipts = [request_batch(b,session=Fixture(),credential="fake-secret",receipt_dir=root/"receipts")
                for b in make_plan(rows,mode="multi")["batches"]]
    mapping, accepted, evidence, binding = [root/n for n in ("mapping","accepted","evidence","binding")]
    mapping.write_text(json.dumps(reviewed))
    accepted.write_text(json.dumps(dict(acceptance,acceptance_identity=aid)))
    evidence.write_bytes(b"fixture")
    inv = materialize_inventory(root, receipts, mapping_sha256=sha256_file(mapping),
                                acceptance_identity=aid, preflight_id="offline", plan_id="offline")
    facts = dict(schema_version="local_acs5_serving_binding_v1",serving_db_sha256="a"*64,
                 inventory_id=inv["inventory_id"],inventory_sha256=sha256_file(root/"inventory.json"),
                 mapping_sha256=sha256_file(mapping),acceptance_sha256=sha256_file(accepted),
                 acceptance_identity=aid,evidence_sha256=sha256_file(evidence),
                 artifact_ids=sorted(x["artifact_id"] for x in inv["artifacts"]),
                 artifact_vintages=list(range(2011,2025)),receipt_sha256s=inv["receipt_sha256s"],
                 physical_rows=28,omission_count=0,omissions_sha256=sha256_json([]))
    binding.write_text(json.dumps(dict(facts,binding_id=sha256_json(facts))))
    staged = stage(root=root,mapping=mapping,acceptance=accepted,evidence=evidence,
                   binding=binding,output=tmp/"stage")
    return reviewed, build_fixture(stage_dir=tmp/"stage", expected_stage_id=staged["stage_id"],output=tmp/"base")


def test_annual_succession(tmp_path, monkeypatch):
    rows, (report,catalog,packages,receipts) = baseline(tmp_path)
    old = report["aggregate_id"]
    monkeypatch.setattr(local,"INITIAL_ID",old)
    monkeypatch.setattr(local,"INITIAL_SHA",report["aggregate_package_sha256"])
    # Carry the existing accepted Macro pointers through the entire transition.
    from core.source_artifacts.catalog import record_key, validate_catalog
    macro = json.loads(monthly.CATALOG.read_text())
    assert len(macro["accepted"]["source"]) == 10 and "acs" in macro["accepted"]["source"]
    catalog["accepted"].update({k:v for k,v in macro["accepted"].items() if k != KIND})
    catalog["immutable_records"] = sorted(catalog["immutable_records"] + macro["immutable_records"],key=record_key)
    validate_catalog(catalog)
    resolver = CatalogPackageResolver(catalog,packages,receipts,tmp_path/"resolver")
    predecessor,_ = resolved_package(local.record(catalog,KIND,old),resolver)
    endpoint = "https://api.census.gov/data/2025/acs/acs5"
    dataset = dict(identifier=endpoint, c_vintage=2025, c_dataset=["acs","acs5"])
    variables = {k:dict(label=v,concept=v,group=k.split("_")[0],predicateType="int") for k,v in VARIABLES.items()}
    provider = dict(dataset=dataset, available=True,
                    summary_level="860", geography_vintage=2020, variables=variables,zctas=["20019"])
    row = dict(rows[-1],acs_vintage=2025,continuity_status="reviewed_same_2020_basis",
               evidence_sha256=sha256_json(provider))
    def approval(mapping, evidence=provider):
        body = dict(vintage=2025, reviewer="fixture",reviewer_disposition="approved",
                    provider_geography_evidence_sha256=sha256_json(evidence),
                    acceptance_identity=row["acceptance_identity"], mappings=[mapping])
        return dict(body,approval_id=sha256_json(body))
    review = dict(predecessor=predecessor,target_month="2026-08",previous_mappings=rows)
    for change in (dict(reviewer_disposition="candidate"),dict(geography_vintage=2010),
                   dict(continuity_status="assumed"),dict(zip5="20020")):
        with pytest.raises(ValueError):
            authorize(**review,provider=provider,approval=approval(dict(row,**change)))
    for bad in ({},dict(provider,available=False),dict(provider,variables={}),dict(provider,geography_vintage=2010),
                dict(provider,dataset=dict(dataset,c_vintage=2024)),
                dict(provider,variables={k:dict(v,predicateType="string") for k,v in variables.items()})):
        with pytest.raises(ValueError):
            authorize(**review,provider=bad,approval=approval(dict(row,evidence_sha256=sha256_json(bad)),bad))
    auth = authorize(**review,provider=provider,approval=approval(row))
    with pytest.raises(ValueError,match="authorization"):
        request_batch(auth["batches"]["batches"][0],session=Fixture(),credential="fake",receipt_dir=tmp_path)
    client = Fixture()
    args = dict(catalog=catalog,resolver=resolver,target_month="2026-08",approval=approval(row),
                provider=provider,session=client,credential="fake-secret",workspace=tmp_path/"delta")
    with pytest.raises(ValueError,match="authorization"):
        acquire(**args,expected_authorization_id="0"*64)
    assert not client.calls
    args["expected_authorization_id"] = auth["authorization_id"]
    candidate = acquire(**args)
    directory = args["workspace"]/auth["authorization_id"]
    (directory/"aggregate.tar").unlink()
    assert acquire(**args) == candidate
    assert client.calls == [endpoint]
    agg = candidate["aggregate"]
    assert agg["artifacts"][:-1] == predecessor["artifacts"]
    assert all(agg["evidence_member_hashes"][k] == v for k,v in predecessor["evidence_member_hashes"].items()
               if k != "inventory.json")
    publication = publish_candidate(candidate=candidate,directory=directory,catalog=catalog,
        publisher=OfflineArtifactPublisher(),repository="fixture/local",git_sha="offline",
        published_at="offline",asset_ids={"source":16,KIND:17},expected_package_sha256=candidate["package_sha256"])
    with pytest.raises(ValueError):
        register_candidate(catalog,candidate,publication[:1])
    updated = register_candidate(catalog,candidate,publication)
    assert register_candidate(updated,candidate,publication) == updated
    assert updated["accepted"] == catalog["accepted"]
    packages.update({16:directory/"source.tar",17:directory/"aggregate.tar"})
    receipts.update({r["receipt_id"]:r for _,r in publication})
    resolver = CatalogPackageResolver(updated,packages,receipts,tmp_path/"registered")
    active = activate_verified(updated,agg,expected_old=old,resolver=resolver)
    assert active["accepted"] == {**catalog["accepted"],KIND:agg["aggregate_id"]}
    with pytest.raises(PublicationError,match="stale"):
        activate_verified(active,agg,expected_old=old,resolver=resolver)
    with pytest.raises(PublicationError,match="conflicting"):
        activate_verified(active,predecessor,expected_old=agg["aggregate_id"],resolver=resolver)
    cached = next(directory.glob("*.json"))
    cached.unlink()
    with pytest.raises(ValueError, match="missing"):
        acquire(**args)
    cached.write_text("{}")
    with pytest.raises(ValueError,match="receipt"):
        acquire(**args)
    assert client.calls == [endpoint]
    # The legacy serving fixture imports its own exact canonical and source-set records.
    from core.source_artifacts.catalog import empty_catalog
    isolated = empty_catalog()
    isolated["immutable_records"] = [r for r in active["immutable_records"] if r not in macro["immutable_records"]]
    isolated["accepted"][KIND] = agg["aggregate_id"]
    check_monthly(tmp_path,monkeypatch,isolated,packages,receipts,agg)


def check_monthly(tmp,monkeypatch,catalog,packages,receipts,agg):
    db = tmp/"market_serving.duckdb"
    with duckdb.connect(str(db)) as con:
        con.execute("""create table fact_timeseries as
            select ? geo_id, last_day(d) as date, 'redfin' source_id, metric_id,
                   base+month(d)+year(d) as value, 'all' property_type_id
            from generate_series(date '2010-01-01',date '2026-08-01',interval 1 month) t(d)
            cross join (values ('median_sale_price_nsa',200000),
            ('median_sale_price_per_sqft',150),('inventory',80)) m(metric_id,base)""",[ZIP])
    history = json.loads(monthly.CATALOG.read_text())
    digest = sha256_file(db)
    local.record(history,"serving_market",monthly.LEGACY)["metadata"]["database_sha256"] = digest
    path = tmp/"history.json"
    path.write_text(json.dumps(history))
    monkeypatch.setattr(monthly,"CATALOG",path)
    monkeypatch.setattr(monthly,"R3_SHA",digest)
    both,sid = monthly.serving_fixture(catalog,packages,receipts,db,tmp,"offline")
    resolver = CatalogPackageResolver(both,packages,receipts,tmp/"monthly-cache")
    result = local.monthly(catalog=both,resolver=resolver,cycle=monthly.CYCLE,
                           serving_id=sid,workspace=tmp/"monthly")
    assert result["metadata"]["cycle_resolution"]["aggregate_id"] == agg["aggregate_id"]
    binding = json.loads((tmp/"monthly/inputs/binding.json").read_text())
    assert binding["eligible_geographies"] == 139
    assert binding["artifact_vintages"] == list(range(2011,2026))
    assert binding["physical_rows"] == 30
    lineage = pd.read_parquet(next((tmp/"monthly/runs").glob("*/acs_mapping_lineage.parquet")))
    inventory = json.loads((tmp/"monthly/inputs/annual/inventory.json").read_text())
    approval_id = inventory["authorizations"][0]["approval"]["approval_id"]
    assert set(lineage.loc[lineage.acs_vintage <= 2024,"mapping_sha256"]) == {agg["mapping_sha256"]}
    assert set(lineage.loc[lineage.acs_vintage == 2025,"mapping_sha256"]) == {approval_id}
