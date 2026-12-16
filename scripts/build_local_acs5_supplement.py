"""Acquire an explicitly reviewed experimental ACS5 ZCTA supplement.

Manual, targeted, opt-in only. Never publishes or changes production pointers.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import requests
from core.source_artifacts.hashing import sha256_json
from sources.census_acs.local_zcta import (EVIDENCE_SHA256, acquire_approved_snapshot,
    build_supplement, evidence_mapping, read_reviewed_evidence)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--evidence',required=True,type=Path)
    p.add_argument('--acceptance',required=True,type=Path)
    p.add_argument('--mapping',required=True,type=Path)
    p.add_argument('--vintage',required=True,type=int)
    p.add_argument('--output',required=True,type=Path)
    a=p.parse_args()
    root=Path('artifacts/local_acs5_experimental').resolve()
    destination=a.output.resolve()
    if not destination.is_relative_to(root) or destination==root or destination.exists():
        raise ValueError('output must be a new path inside artifacts/local_acs5_experimental')
    files=read_reviewed_evidence(a.evidence)
    candidates=evidence_mapping(files,Path('config/geo_manifest.generated.csv'))
    acceptance=json.loads(a.acceptance.read_text()); identity=acceptance.pop('acceptance_identity')
    if sha256_json(acceptance)!=identity or acceptance['evidence_sha256']!=EVIDENCE_SHA256:
        raise ValueError('invalid evidence acceptance identity')
    if acceptance['candidate_mappings']!=candidates:
        raise ValueError('acceptance candidates do not match reviewed evidence')
    mapping_bytes=a.mapping.read_bytes(); reviewed=json.loads(mapping_bytes)
    if not isinstance(reviewed,list) or not reviewed: raise ValueError('reviewed mapping list required')
    allowed={(m['zip_geo_id'],m['acs_vintage']):m for m in candidates}
    seen=set()
    for row in reviewed:
        key=(row['zip_geo_id'],row['acs_vintage']);candidate=allowed.get(key)
        if (key in seen or candidate is None or any(row.get(k)!=v for k,v in candidate.items())
                or row.get('acceptance_identity')!=identity or row.get('reviewer_disposition')!='approved'
                or not row.get('reviewer')): raise ValueError('invalid, unreviewed, or unscoped mapping')
        seen.add(key)
    credential=os.environ.get('CENSUS_API_KEY','').strip()
    results=acquire_approved_snapshot(a.vintage,reviewed,session=requests.Session(),credential=credential)
    now=datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
    manifest=build_supplement(destination,results,mapping_sha256=hashlib.sha256(mapping_bytes).hexdigest(),
        evidence_sha256=EVIDENCE_SHA256,retrieved_at=now,artifact_created_at=now)
    print('Experimental artifact:',manifest['artifact_id'])
if __name__=='__main__':main()
