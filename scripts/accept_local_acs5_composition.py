"""Read-only acceptance of acquired ACS5 supplement with frozen August R3.

Does not write evidence, change databases, construct features, or score regimes.
"""
from __future__ import annotations
import argparse
import json
from collections import Counter
from pathlib import Path
import numpy as np
import pandas as pd
from core.source_artifacts.hashing import sha256_file
from regime.local_acs5_input import (compose_verified_inventory, safe_local_percent_change,
                                      verify_supplement_inventory)
from sources.census_acs.local_zcta import reconcile_observations
from sources.census_acs.local_zcta_batch import CORE_13

R3_SHA='2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c'
MAPPING_SHA='96d57c1fbf9713b368ca4e8b0c42b3d2d5c7fc493b1214bb3e0107b9e14ced0e'
INVENTORY_ID='aeb38a36e23e7d2f28ff873810bf659f0a86b02475024875025384521bed68fc'
EVIDENCE_SHA='5045942af2c6224f28f63259841b5b3af8a16e447b13473a6bfc84bbd3a01aa3'


def accept(*, db: Path, root: Path, mapping: Path, evidence: Path) -> dict:
    inventory_path=root/'inventory.json'
    inputs=sorted(p for p in root.rglob('*') if p.is_file())+[db,mapping,evidence]
    if any(p.is_symlink() for p in inputs) or len(set(inputs))!=len(inputs):raise ValueError('invalid acceptance input files')
    before={str(p):sha256_file(p) for p in inputs}
    if before[str(db)]!=R3_SHA or before[str(mapping)]!=MAPPING_SHA or before[str(evidence)]!=EVIDENCE_SHA:
        raise ValueError('frozen input SHA256 mismatch')
    mappings=json.loads(mapping.read_text());pairs={(m['zip_geo_id'],m['acs_vintage']) for m in mappings}
    if len(mappings)!=1476 or len(pairs)!=1476 or any(m.get('reviewer_disposition')!='approved' for m in mappings):raise ValueError('approved mapping scope mismatch')
    inventory,receipts,records,physical=verify_supplement_inventory(inventory_path,INVENTORY_ID,MAPPING_SHA)
    if len(receipts)!=23 or len(inventory['artifacts'])!=14 or len(records)!=1476:raise ValueError('acquisition scope mismatch')
    if any(r['http_status']!=200 or r['missing'] for r in receipts):raise ValueError('requested provider identities missing')
    expected,omissions=reconcile_observations(records);classes=Counter(o['classification'] for o in omissions)
    if (len(expected)!=2897 or len(omissions)!=55 or sum(v for k,v in classes.items() if k.startswith('provider_sentinel:'))!=54 or classes['provider_null']!=1
            or any(o.get('variable')!='B19013_001E' for o in omissions)):
        raise ValueError('receipt observation or omission counts differ')
    counts=Counter(x['metric_id'] for x in expected)
    if counts!={'census_acs5_pop_total':1476,'census_acs5_median_household_income':1421}:raise ValueError('canonical source metric counts mismatch')
    map_by_native={(m['zcta_geo_id'],m['acs_vintage']):m for m in mappings}
    if len(map_by_native)!=1476:raise ValueError('unexpected duplicate native mapping')
    core=[r for r in expected if map_by_native[(r['geo_id'],r['acs_vintage'])]['zip5'] in CORE_13]
    if len(core)!=364:raise ValueError('core reference observation coverage mismatch')
    eligible,combined,derived,lineages,dbhash=compose_verified_inventory(db,R3_SHA,inventory_path,INVENTORY_ID,mapping,MAPPING_SHA)
    if len(eligible)!=139 or dbhash!=R3_SHA:raise ValueError('Local geography universe mismatch')
    observed=combined[combined.metric_origin.isin(['census_acs5_pop_total','census_acs5_median_household_income'])]
    actual=Counter(observed.canonical_metric_key)
    if actual!={'population':1476,'median_household_income':1421}:raise ValueError('Local source observations missing or synthesized')
    if len(lineages[0])!=2897:raise ValueError('Local source lineage mismatch')
    if not set(derived.canonical_metric_key)<= {'price_to_income'} or not np.isfinite(derived.value.astype(float)).all():raise ValueError('invalid derived metric')
    lin=lineages[1]
    if not lin.empty:
        if not lin.component_source_geo_id.eq(lin.geo_id).all():raise ValueError('non-Local derived input')
        income=lin[lin.component_metric_key.eq('median_household_income')]
        if (income.component_value<=0).any() or ((pd.to_datetime(income.component_source_date).dt.year<=2020)&(pd.to_datetime(income.date).dt.year>=2021)).any():raise ValueError('invalid income denominator or geography carry-forward')
        if set(lin.component_metric_key)!={'median_sale_price','median_household_income'}:raise ValueError('unexpected price-to-income inputs')
        panel=lin.pivot(index=['geo_id','date','derived_metric_key'],columns='component_metric_key',values='component_value').reset_index()
        proof=derived.merge(panel,left_on=['geo_id','date','canonical_metric_key'],right_on=['geo_id','date','derived_metric_key'],validate='one_to_one',how='outer',indicator=True)
        if not proof['_merge'].eq('both').all() or not np.allclose(proof['value'].astype(float),proof['median_sale_price'].astype(float)/proof['median_household_income'].astype(float),rtol=1e-12,atol=0):raise ValueError('price-to-income component reconciliation failed')
    probe=safe_local_percent_change(pd.Series([0.0,10.0]))
    if not pd.isna(probe.iloc[1]):raise ValueError('undefined zero-denominator change must be missing')
    zeros=int((observed[observed.canonical_metric_key.eq('population')].value==0).sum())
    after={str(p):sha256_file(p) for p in inputs}
    if before!=after or sorted(p for p in root.rglob('*') if p.is_file())!=sorted(p for p in inputs if p.is_relative_to(root)):
        raise ValueError('acceptance inputs changed during read')
    return {'status':'passed','inventory_id':INVENTORY_ID,'receipt_count':23,'artifact_count':14,'eligible_zip_markets':139,
            'population_observations':1476,'income_observations':1421,'income_sentinels':54,'income_nulls':1,
            'core_observations':364,'zero_population_facts_preserved':zeros,'price_to_income_observations':len(derived),
            'inputs_sha256_unchanged':True,'regime_scoring_performed':False,
            'remaining_gate':'Longitudinal features must segment at material or unverified geography changes before L-B1 scoring.'}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db',type=Path,required=True);p.add_argument('--root',type=Path,required=True)
    p.add_argument('--mapping',type=Path,required=True);p.add_argument('--evidence',type=Path,required=True);a=p.parse_args()
    print(json.dumps(accept(db=a.db,root=a.root,mapping=a.mapping,evidence=a.evidence),sort_keys=True,indent=2))
if __name__=='__main__':main()
