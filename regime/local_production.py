"""Versioned Local production model on the shared Local engine and governed inputs."""
from __future__ import annotations
import json,platform,re,subprocess,sys
from pathlib import Path
import duckdb,numpy as np,pandas as pd,pyarrow
from core.source_artifacts.hashing import sha256_json
from regime._00_config_loader import RegimeConfig,validate_regime_config
from regime.artifacts import RegimeArtifactStore
from regime.local_acs5_input import compose_verified_inventory_for_serving,verify_supplement_inventory
from regime.local_engine import calculate
from regime.serving_input import sha256_file
from sources.census_acs.local_zcta import reconcile_observations
from sources.census_acs.local_zcta_batch import load_acceptance,mapping_review

MODEL='local_production_v1'
APPROVED_CONFIG_ID='569b2cc2aaf20af9fdb3791387dd93773b74e4d9a4a149ce35fa62063ceaaa26'
CONFIG_DIR=Path('config/local_production_v1')
GEO_MANIFEST=Path('config/geo_manifest.generated.csv')
CONFIG_FILES=[CONFIG_DIR/x for x in ('feature_registry.csv','metric_dimension_registry.csv','axis_registry.csv','normalization_registry.csv','policy.json')]+[Path('config/source_metric_registry.csv'),GEO_MANIFEST,Path('config/derived_input_freshness_registry.csv')]


def config_identity():
    files={str(p):sha256_file(p) for p in CONFIG_FILES}
    return sha256_json(files),files


def load_config():
    source=pd.read_csv('config/source_metric_registry.csv',dtype=str).fillna('')
    frames=[pd.read_csv(CONFIG_DIR/x,dtype=str).fillna('') for x in ('feature_registry.csv','metric_dimension_registry.csv','axis_registry.csv')]
    config=RegimeConfig(source,*frames);validate_regime_config(config);return config


def validate_geography(acceptance,manifest,mapping):
    eligible=manifest[manifest.level.eq('zip') & manifest.include_redfin.eq('1')]
    if eligible.geo_slug.duplicated().any():raise ValueError('duplicate eligible geography')
    review=pd.DataFrame(mapping_review(acceptance,eligible.to_dict('records'))).rename(columns={'zip_geo_id':'geo_id'})
    if review.cohort.eq('relationship_unverified').any():raise ValueError('unverified geographic relationship')
    candidates={(m['zip_geo_id'],m['acs_vintage']):m for m in acceptance['candidate_mappings']}
    if len(candidates)!=len(acceptance['candidate_mappings']) or len(mapping)!=len(candidates):raise ValueError('mapping scope mismatch')
    seen=set()
    for row in mapping:
        key=(row['zip_geo_id'],row['acs_vintage']);base=candidates.get(key)
        if key in seen or base is None or any(row.get(k)!=v for k,v in base.items()) or row.get('reviewer_disposition')!='approved' or not row.get('reviewer') or row.get('acceptance_identity')!=acceptance['acceptance_identity']:raise ValueError('mapping approval mismatch')
        seen.add(key)
    return review


def geography_status(eligible,assignments,cutoff):
    q=assignments.copy();q['date']=pd.to_datetime(q.date);ever=set(q[q.date.le(cutoff)].geo_id);current=set(q[q.date.eq(cutoff)].geo_id)
    result=eligible.copy();result['eligible']=True;result['ever_classified']=result.geo_id.isin(ever);result['classified_at_cutoff']=result.geo_id.isin(current)
    result['status']=np.where(result.classified_at_cutoff,'classified','insufficient_evidence');return result



def reporting_coverage(eligible,frames,cohorts,cutoff):
    """The reporting-date view, separate from the engine's full-history coverage."""
    lookup=cohorts[['geo_id','cohort']];rows=[]
    for stage,name in [('eligible','eligible_geographies'),('source','source_metrics'),('features','features'),('normalized','normalized_features'),('metrics','metric_scores'),('aligned','aligned_metric_scores'),('dimensions','dimension_scores'),('coordinates','coordinates'),('assignments','regime_assignments')]:
        frame=eligible if stage=='eligible' else frames[name]
        date='evaluation_date' if 'evaluation_date' in frame.columns else 'date' if 'date' in frame.columns else None
        if date:frame=frame[pd.to_datetime(frame[date]).le(cutoff)]
        counts=frame[['geo_id']].drop_duplicates().merge(lookup,on='geo_id',how='left').groupby('cohort').size()
        rows.extend({'stage':stage,'cohort':key,'geographies':int(value)} for key,value in counts.items())
    return pd.DataFrame(rows,columns=['stage','cohort','geographies'])

def _execute(*,resolution=None,db_path,db_sha256,inventory_path,inventory_id,mapping_path,mapping_sha256,evidence_path,evidence_sha256,acceptance_path,acceptance_sha256,acceptance_id,expected_config_id,reporting_month,run_id,artifact_root,input_binding_path=None):
    if resolution is not None and (input_binding_path is None or resolution['target_month'] != reporting_month):
        raise ValueError('monthly resolution requires matching month and binding')
    if not re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',reporting_month):raise ValueError('reporting_month must be YYYY-MM')
    if not run_id.startswith('local_production_'):raise ValueError('production run identity required')
    for value in (db_sha256,inventory_id,mapping_sha256,evidence_sha256,acceptance_sha256,acceptance_id,expected_config_id):
        if not re.fullmatch(r'[0-9a-f]{64}',value):raise ValueError('explicit lowercase SHA-256 identity required')
    db_path,inventory_path,mapping_path,evidence_path,acceptance_path,artifact_root=map(Path,(db_path,inventory_path,mapping_path,evidence_path,acceptance_path,artifact_root))
    store=RegimeArtifactStore(artifact_root);out=store.run_dir(run_id)
    if out.exists():raise FileExistsError(out)
    if any(out.resolve().is_relative_to(p.resolve()) for p in (db_path.parent,inventory_path.parent,Path('artifacts/local_regime_l0'),Path('artifacts/local_regime_lb1'),Path('artifacts/local_regime_lc3'))):raise ValueError('output overlaps frozen inputs')
    actual_config,hashes=config_identity()
    if expected_config_id!=APPROVED_CONFIG_ID or actual_config!=APPROVED_CONFIG_ID:raise ValueError('production configuration identity mismatch')
    if sha256_file(db_path)!=db_sha256 or sha256_file(mapping_path)!=mapping_sha256 or sha256_file(evidence_path)!=evidence_sha256:raise ValueError('input identity mismatch')
    acceptance=load_acceptance(acceptance_path,expected_sha256=acceptance_sha256,expected_id=acceptance_id)
    mapping=json.loads(mapping_path.read_text());manifest=pd.read_csv(GEO_MANIFEST,dtype=str).fillna('');review=validate_geography(acceptance,manifest,mapping)
    paths=sorted({p for p in inventory_path.parent.rglob('*') if p.is_file()}|{db_path,mapping_path,evidence_path,acceptance_path})
    if any(p.is_symlink() for p in paths):raise ValueError('symlink in source inputs')
    before={str(p):sha256_file(p) for p in paths}
    config=load_config()
    input_dimensions=config.metric_dimensions[config.metric_dimensions.canonical_metric_key.isin(['median_sale_price','median_ppsf','active_inventory'])].copy()
    input_config=RegimeConfig(config.source_metrics,config.features,input_dimensions,config.axes)
    eligible,combined,_,lineages,_=compose_verified_inventory_for_serving(db_path,db_sha256,inventory_path,inventory_id,mapping_path,mapping_sha256,input_config=input_config)
    verified_inventory,receipts,records,physical=verify_supplement_inventory(inventory_path,inventory_id,mapping_sha256);_,omissions=reconcile_observations(records)
    from regime.local_acs5_successor import additions
    mapping = mapping + additions(verified_inventory)
    binding_id=None;binding_sha256=None
    if input_binding_path is not None:
        from regime.local_acs5_governed import validate_binding,verify_resolved
        binding_path=Path(input_binding_path)
        if binding_path.is_symlink():raise ValueError('symlink in input binding')
        binding_sha256=sha256_file(binding_path);binding=json.loads(binding_path.read_text())
        binding_id=validate_binding(binding,db_sha256=db_sha256,inventory_id=inventory_id,inventory_sha256=sha256_file(inventory_path),mapping_sha256=mapping_sha256,evidence_sha256=evidence_sha256,acceptance_sha256=acceptance_sha256,acceptance_id=acceptance_id)
        if resolution and resolution['binding_id'] != binding_id:
            raise ValueError('monthly binding identity mismatch')
        verify_resolved(binding,eligible,combined,review,lineages[0],omissions,mapping,verified_inventory,receipts,physical)
        before[str(binding_path)]=binding_sha256;paths=sorted(set(paths)|{binding_path})
    cutoff=pd.Period(reporting_month,freq='M').end_time.normalize();lineage=lineages[0].copy()
    frames=calculate(eligible,combined,review,config,omissions=omissions,mapping=mapping,normalization_path=CONFIG_DIR/'normalization_registry.csv')
    frames['acs_mapping_lineage']=lineage;frames['geography_status']=geography_status(eligible,frames['regime_assignments'],cutoff)
    frames['reporting_coverage_by_cohort']=reporting_coverage(eligible,frames,review,cutoff)
    latest_evaluation=pd.to_datetime(frames['aligned_metric_scores'].evaluation_date).max()
    if before!={str(p):sha256_file(p) for p in paths} or config_identity()!=(actual_config,hashes):raise ValueError('input changed during calculation')
    meta={'input_binding_id':binding_id,'input_binding_sha256':binding_sha256,'cycle_resolution':resolution,'input_mode':'catalog' if resolution else 'offline','model_id':MODEL,'model_status':'governed_production_policy','reporting_month':reporting_month,'reporting_cutoff':str(cutoff.date()),'reporting_date':str(cutoff.date()),'latest_engine_evaluation_date':str(latest_evaluation.date()) if pd.notna(latest_evaluation) else None,'historical_score_semantics':'full_snapshot_restated','serving_db_sha256':db_sha256,'inventory_id':inventory_id,'mapping_sha256':mapping_sha256,'evidence_sha256':evidence_sha256,'acceptance_sha256':acceptance_sha256,'acceptance_identity':acceptance_id,'configuration_identity':actual_config,'config_hashes':hashes,'input_sha256':before,'git_sha':subprocess.run(['git','rev-parse','HEAD'],capture_output=True,text=True,check=True).stdout.strip(),'git_dirty':bool(subprocess.run(['git','status','--porcelain'],capture_output=True,text=True,check=True).stdout.strip()),'python_version':sys.version,'platform':platform.platform(),'pandas_version':pd.__version__,'numpy_version':np.__version__,'duckdb_version':duckdb.__version__,'pyarrow_version':pyarrow.__version__,'property_type_id':'all','point_in_time_reconstruction':False}
    artifact_root.mkdir(parents=True,exist_ok=True);out.mkdir(exist_ok=False);store.initialize_run(run_id,experiment_id=MODEL,metadata=meta,overwrite=True)
    try:
        for name,frame in frames.items():store.write_dataframe(run_id,name,frame)
        if before!={str(p):sha256_file(p) for p in paths} or config_identity()!=(actual_config,hashes):raise ValueError('input changed during artifact writing')
        check=store.verify_run(run_id)
        if check.empty or not check['exists'].all() or not check['hash_matches'].all():raise ValueError('run integrity failure')
        store.update_manifest(run_id,status='complete');return store.read_manifest(run_id)
    except Exception as exc:
        store.update_manifest(run_id,status='failed',metadata_updates={'error_type':type(exc).__name__,'error_message':str(exc)});raise

def run_offline(**inputs):
    """L-P1 reproduction only. Never claim a catalog resolution."""
    return _execute(resolution=None, **inputs)
