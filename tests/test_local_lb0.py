import hashlib
from pathlib import Path
import duckdb
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from regime.pandas_compat import MONTH_END
from regime.local_lb0 import load_local_config, load_local_input, run_local_lb0
from regime._00_config_loader import load_regime_config
from regime._03_metric_scorer import score_metrics
from regime._04_asof_aligner import align_metric_scores_asof
from regime._05_dimension_scorer import score_dimensions
from regime._06_axis_engine import score_axes
from regime._07_coordinate_engine import build_coordinates
from regime._08_geometry_engine import assign_geometry
from regime._09_regime_assignment import assign_regimes

ZIP = '20019_district_of_columbia_dc__zip'
COUNTY = 'district_of_columbia_dc__county'


def make_db(path):
    con = duckdb.connect(str(path))
    con.execute('create table fact_timeseries(geo_id varchar, date date, source_id varchar, metric_id varchar, value double, property_type_id varchar)')
    rows = []
    for i, d in enumerate(pd.date_range('2015-01-31', periods=60, freq=MONTH_END)):
        for metric, factor in [('median_sale_price_nsa', 1000), ('median_sale_price_per_sqft', 10), ('inventory', 1)]:
            rows += [(ZIP, d.date(), 'redfin', metric, factor * (i+10), 'all'),
                     (ZIP, d.date(), 'redfin', metric, 999999, '6'),
                     (COUNTY, d.date(), 'redfin', metric, 999999, 'all')]
    rows.append(('united_states__nation', '2020-01-31', 'fred_macro', 'fedfunds', 20, 'all'))
    con.executemany('insert into fact_timeseries values (?,?,?,?,?,?)', rows)
    con.close()
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_config_policies_and_macro_isolation():
    macro = load_regime_config(); local = load_local_config()
    assert dict(zip(local.metric_dimensions.canonical_metric_key, local.metric_dimensions.metric_weight)) == {'median_sale_price':'0.5','median_ppsf':'0.5','active_inventory':'1.0'}
    assert set(zip(local.axes.axis, local.axes.dimension, local.axes.dimension_weight)) == {('demand','price','1.0'),('supply','supply','1.0')}
    for _, row in local.features.iterrows():
        assert row.equals(macro.features[macro.features.feature_key.eq(row.feature_key)].iloc[0])
    assert set(macro.axes.dimension) > set(local.axes.dimension)


def test_input_selection_and_hash(tmp_path):
    path = tmp_path/'input.duckdb'; sha = make_db(path)
    eligible, facts, got = load_local_input(path, sha, load_local_config())
    assert got == sha == hashlib.sha256(path.read_bytes()).hexdigest()
    assert ZIP in set(eligible.geo_id) and set(facts.geo_id) == {ZIP}
    assert len(facts) == 180 and facts.value.max() < 999999
    with pytest.raises(ValueError, match='SHA256'):
        load_local_input(path, '0'*64, load_local_config())


def test_shared_scoring_geometry_and_broadcast_isolation():
    config = load_local_config()
    scores = pd.DataFrame([{'geo_id': ZIP, 'date': pd.Timestamp('2020-01-31'), 'canonical_metric_key':'median_sale_price','feature_key':'redfin_median_sale_price_level','feature_score':0.5}, {'geo_id': ZIP, 'date':pd.Timestamp('2020-01-31'),'canonical_metric_key':'active_inventory','feature_key':'redfin_inventory_level','feature_score':-0.5}])
    metrics=score_metrics(scores, config=config)
    assert set(metrics.feature_weight_sum.round(2)) == {0.35,0.4}
    national = metrics.iloc[[0]].copy(); national['geo_id']='united_states__nation'; national['canonical_metric_key']='fedfunds'
    aligned=align_metric_scores_asof(pd.concat([metrics,national]), local_geo_ids={ZIP})
    assert set(aligned.canonical_metric_key)=={'median_sale_price','active_inventory'}
    dims=score_dimensions(aligned, config=config, model='local')
    assert set(dims.metric_weight_sum)=={0.5,1.0}
    axes=score_axes(dims,config=config)
    coords=build_coordinates(axes); geometry=assign_geometry(coords); assignments=assign_regimes(geometry,regime_type='local')
    assert coords.iloc[0].x_supply == -0.5 and coords.iloc[0].y_demand == 0.5
    assert assignments.iloc[0].regime_type == 'local' and assignments.iloc[0].major_regime == 'expansion'


def test_local_artifact_pipeline(tmp_path):
    path=tmp_path/'input.duckdb'; sha=make_db(path)
    result=run_local_lb0(db_path=path, expected_sha256=sha,run_id='lb0_test',artifact_root=tmp_path/'runs')
    assert result['status']=='complete'
    assert result['metadata']['model_id']=='local_lb0_v1'
    assert result['metadata']['serving_db_sha256']==sha
    assert len(result['metadata']['config_hashes'])==6
    normalized=pd.read_parquet(tmp_path/'runs/lb0_test/normalized_features.parquet')
    assert normalized.date.min() == pd.Timestamp('2018-11-30')
    assert set(normalized.loc[normalized.date.eq(normalized.date.min()), 'feature_key']) == {
        'redfin_median_sale_price_level', 'redfin_median_ppsf_level', 'redfin_inventory_level'}
    assert hashlib.sha256(path.read_bytes()).hexdigest()==sha
    with pytest.raises(Exception):
        run_local_lb0(db_path=path, expected_sha256=sha,run_id='lb0_test',artifact_root=tmp_path/'runs')


def test_missing_local_metric_fails_preflight(tmp_path):
    path = tmp_path / 'input.duckdb'
    make_db(path)
    with duckdb.connect(str(path)) as con:
        con.execute("delete from fact_timeseries where geo_id=? and metric_id='inventory'", [ZIP])
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match='active_inventory'):
        load_local_input(path, sha, load_local_config())


def test_eligible_geography_with_no_observations_is_preserved(tmp_path):
    path = tmp_path / 'input.duckdb'
    sha = make_db(path)
    eligible, facts, _ = load_local_input(path, sha, load_local_config())
    assert len(eligible) > 1
    assert set(facts.geo_id) == {ZIP}
