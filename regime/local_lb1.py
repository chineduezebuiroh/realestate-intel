"""Experimental Local L-B1; verified inputs and geography-segmented ACS features."""
from __future__ import annotations
import json
import platform
import subprocess
import sys
from collections import Counter
from pathlib import Path
import duckdb
import numpy as np
import pandas as pd
import pyarrow
from regime._00_config_loader import RegimeConfig, validate_regime_config
from regime._01_feature_engine import build_feature_matrix_with_lineage
from regime._02_feature_normalizer import normalize_features
from regime._03_metric_scorer import score_metrics
from regime._04_asof_aligner import align_metric_scores_asof
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes
from regime.artifacts import RegimeArtifactStore
from regime.derived_metrics import build_derived_metrics_with_lineage
from regime.freshness import evaluate_derived_input_freshness
from regime.local_acs5_input import compose_verified_inventory, verify_supplement_inventory
from regime.serving_input import sha256_file
from sources.census_acs.local_zcta_batch import load_acceptance, mapping_review
from sources.census_acs.local_zcta import reconcile_observations

MODEL='local_lb1_v1'
CONFIG_DIR=Path('config/local_lb1')
GEO_MANIFEST=Path('config/geo_manifest.generated.csv')
FRESHNESS=Path('config/derived_input_freshness_registry.csv')
CONFIG_FILES=[CONFIG_DIR/x for x in ('feature_registry.csv','metric_dimension_registry.csv','axis_registry.csv','normalization_registry.csv')]+[Path('config/source_metric_registry.csv'),GEO_MANIFEST,FRESHNESS]
R3_SHA='2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c'
MAPPING_SHA='96d57c1fbf9713b368ca4e8b0c42b3d2d5c7fc493b1214bb3e0107b9e14ced0e'
INVENTORY_ID='aeb38a36e23e7d2f28ff873810bf659f0a86b02475024875025384521bed68fc'
EVIDENCE_SHA='5045942af2c6224f28f63259841b5b3af8a16e447b13473a6bfc84bbd3a01aa3'
ACS_KEYS={'population','median_household_income','price_to_income'}
TRANSITION=pd.Timestamp('2021-01-01')


def load_config():
    source=pd.read_csv('config/source_metric_registry.csv',dtype=str).fillna('')
    frames=[pd.read_csv(CONFIG_DIR/x,dtype=str).fillna('') for x in ('feature_registry.csv','metric_dimension_registry.csv','axis_registry.csv')]
    config=RegimeConfig(source,*frames);validate_regime_config(config);return config


def continuity_review(acceptance, manifest, mapping):
    eligible=manifest[manifest.level.eq('zip') & manifest.include_redfin.eq('1')]
    review=pd.DataFrame(mapping_review(acceptance,eligible.to_dict('records')))
    counts=Counter(review.cohort)
    expected={'continuous_geography_screen_pass':74,'boundary_discontinuity':29,'new_2020_basis':6,'discontinued_after_2010_basis':1,'never_matched':29}
    if len(eligible)!=139 or dict(counts)!=expected:raise ValueError('continuity cohorts differ from reviewed universe')
    candidates={(m['zip_geo_id'],m['acs_vintage']):m for m in acceptance['candidate_mappings']}
    if len(mapping)!=1476 or len(candidates)!=1476:raise ValueError('approved mapping scope mismatch')
    seen=set()
    for row in mapping:
        k=(row['zip_geo_id'],row['acs_vintage']);base=candidates.get(k)
        if k in seen or base is None or any(row.get(x)!=v for x,v in base.items()) or row.get('reviewer_disposition')!='approved' or not row.get('reviewer') or row.get('acceptance_identity')!=acceptance['acceptance_identity']:
            raise ValueError('approved mapping differs from reviewed candidate')
        seen.add(k)
    return review.rename(columns={'zip_geo_id':'geo_id'})


from regime.local_engine import _derive_local, invalidation_windows, segmented_features, contributions, calculate

def run(*,db_path,inventory_path,mapping_path,evidence_path,acceptance_path,run_id,artifact_root):
    if not run_id.startswith('local_lb1_'):raise ValueError('L-B1 run ID must start with local_lb1_')
    if RegimeArtifactStore(artifact_root).run_exists(run_id):raise ValueError('L-B1 run ID already exists')
    db_path=Path(db_path);inventory_path=Path(inventory_path);mapping_path=Path(mapping_path);evidence_path=Path(evidence_path);acceptance_path=Path(acceptance_path)
    output=Path(artifact_root).resolve()
    forbidden=[inventory_path.parent.resolve(),db_path.parent.resolve(),Path('artifacts/local_regime_l0').resolve()]
    if any(output==p or output.is_relative_to(p) for p in forbidden):raise ValueError('run output must not be inside frozen inputs or L-B0 artifacts')
    input_files=sorted(p for p in inventory_path.parent.rglob('*') if p.is_file())
    if any(p.is_symlink() for p in input_files):raise ValueError('symlink in supplement input')
    input_hashes={str(p):sha256_file(p) for p in input_files}
    if sha256_file(evidence_path)!=EVIDENCE_SHA:raise ValueError('acquisition evidence archive hash mismatch')
    acceptance=load_acceptance(acceptance_path);mapping=json.loads(mapping_path.read_text());manifest=pd.read_csv(GEO_MANIFEST,dtype=str).fillna('')
    review=continuity_review(acceptance,manifest,mapping);config=load_config()
    eligible,combined,_,source_lineages,_=compose_verified_inventory(db_path,R3_SHA,inventory_path,INVENTORY_ID,mapping_path,MAPPING_SHA)
    store=RegimeArtifactStore(artifact_root)
    hashes={str(p):sha256_file(p) for p in CONFIG_FILES}
    git_sha=subprocess.run(['git','rev-parse','HEAD'],text=True,capture_output=True,check=True).stdout.strip()
    dirty=bool(subprocess.run(['git','status','--porcelain'],text=True,capture_output=True,check=True).stdout.strip())
    metadata={'model_id':MODEL,'experimental':True,'serving_db_sha256':R3_SHA,'inventory_id':INVENTORY_ID,'inventory_sha256':sha256_file(inventory_path),'mapping_sha256':MAPPING_SHA,'evidence_archive_sha256':EVIDENCE_SHA,'acceptance_identity':acceptance['acceptance_identity'],'acceptance_sha256':sha256_file(acceptance_path),'config_hashes':hashes,'git_sha':git_sha,'git_worktree_dirty':dirty,'python_version':sys.version,'platform':platform.platform(),'pandas_version':pd.__version__,'duckdb_version':duckdb.__version__,'numpy_version':np.__version__,'pyarrow_version':pyarrow.__version__,'property_type_id':'all','point_in_time_reconstruction':False}
    store.initialize_run(run_id,experiment_id=MODEL,metadata=metadata)
    try:
        _,_,records,_=verify_supplement_inventory(inventory_path,INVENTORY_ID,MAPPING_SHA)
        _,omissions=reconcile_observations(records)
        frames=calculate(eligible,combined,review,config,omissions=omissions,mapping=mapping);frames['acs_mapping_lineage']=source_lineages[0]
        for name,frame in frames.items():store.write_dataframe(run_id,name,frame)
        if (sha256_file(db_path)!=R3_SHA or sha256_file(mapping_path)!=MAPPING_SHA or sha256_file(evidence_path)!=EVIDENCE_SHA
                or sha256_file(inventory_path)!=metadata['inventory_sha256'] or sha256_file(acceptance_path)!=metadata['acceptance_sha256']
                or {str(p):sha256_file(p) for p in inventory_path.parent.rglob('*') if p.is_file()}!=input_hashes):
            raise ValueError('input changed during run')
        check=store.verify_run(run_id)
        if check.empty or not check['exists'].all() or not check['hash_matches'].all():raise RuntimeError('artifact verification failed')
        store.update_manifest(run_id,status='complete');return store.read_manifest(run_id)
    except Exception as exc:
        store.update_manifest(run_id,status='failed',metadata_updates={'error_type':type(exc).__name__,'error_message':str(exc)});raise
