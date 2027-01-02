"""Discovery reads explicit local roots only; retrieval scripts never run in tests."""
from copy import deepcopy
from collections import Counter
import json
from pathlib import Path
import socket

import pytest

from test_acs_readiness import annual, dump
from jobs.monthly_refresh import acs_readiness, acs_readiness_discover as discovery
from sources.census_acs.artifact import PRODUCTS


@pytest.fixture
def local(annual, tmp_path, monkeypatch):
    spec, records, add = annual
    def prepare():
        for index, rec in enumerate(records):
            source = rec['metadata']['source_id']
            rec.update(logical_artifact_uri=f"artifact://source/{source}/{rec['object_id']}",
                remote_repository='owner/repository', release_id=100+index, asset_id=1000+index,
                release_tag='source-artifact/'+source+'/'+rec['object_id'],
                asset_filename=rec['object_id']+'.tar', publication_receipt_id='publication_receipt__fixture')
            rec['metadata']['observation_max'] = rec['metadata']['provider_release_id'].rsplit(':',1)[1]+'-12-31'
        dump(Path(spec['catalog']), {'immutable_records': records})
    prepare()
    monkeypatch.setattr(discovery, 'repository_inputs', lambda root: deepcopy(spec))
    monkeypatch.setattr(discovery, 'geography_plan', acs_readiness.geography_plan)
    monkeypatch.setattr(socket.socket, 'connect', lambda *args: pytest.fail('network access during discovery'))
    return spec, records, add, prepare


def run(local, tmp_path, name='discovery'):
    report = discovery.discover(Path('.'), [tmp_path], tmp_path/name)
    return report, acs_readiness.read_json(tmp_path/name/'inputs.json')


def test_discovers_all_exact_packages_without_mappings(local, tmp_path):
    spec, records, _, _ = local
    before = {p: Path(p).read_bytes() for p in spec['packages'].values()}
    report, inputs = run(local, tmp_path)
    assert len(inputs['packages']) == len(records) == 4
    assert all(Path(path).is_absolute() for path in inputs['packages'].values())
    assert all(p['status'] == 'package_verified' for p in report['packages'])
    assert len(inputs['evidence']) == 4
    assert before == {p: Path(p).read_bytes() for p in before}
    result = acs_readiness.evaluate(inputs, Path('.'))
    assert result['validation']['source_availability'] == 'pass'
    assert result['validation']['historical_acceptance'] == 'blocked'


def test_missing_package_exact_authenticated_retrieval(local, tmp_path):
    spec, records, _, _ = local
    first = records[0]
    Path(spec['packages'][first['object_id']]).unlink()
    report, inputs = run(local, tmp_path)
    assert first['object_id'] not in inputs['packages']
    assert report['packages'][0]['status'] == 'missing_local_package'
    script = (tmp_path/'discovery/retrieve-missing.sh').read_text()
    assert 'repos/owner/repository/releases/assets/1000' in script
    assert 'shasum -a 256 -c -' in script and 'set -C' in script
    assert 'api.census.gov' not in script
    assert not (tmp_path/'discovery/retrieved-packages').exists()


def test_hash_matching_not_filename_matching(local, tmp_path):
    spec, records, _, _ = local
    path = Path(spec['packages'][records[0]['object_id']])
    path.rename(tmp_path/'renamed-original.tar')
    report, inputs = run(local, tmp_path)
    assert inputs['packages'][records[0]['object_id']] == str(tmp_path/'renamed-original.tar')
    assert report['packages'][0]['status'] == 'package_verified'


def test_corrupt_filename_match_and_extracted_cache_are_not_verified(local, tmp_path):
    spec, records, _, _ = local
    rec = records[0]
    path = Path(spec['packages'][rec['object_id']])
    path.write_bytes(b'wrong package')
    report, inputs = run(local, tmp_path)
    row = report['packages'][0]
    assert rec['object_id'] not in inputs['packages']
    assert row['status'] == 'missing_local_package'
    assert row['extracted_caches_not_original_packages']


def test_duplicate_vintage_does_not_choose_arbitrary_parent(local, tmp_path):
    spec, _, add, prepare = local
    add('census_acs1', 2022, suffix='another')
    prepare()
    report, inputs = run(local, tmp_path)
    assert any(n['code'] == 'duplicate_same_vintage_identities' for n in report['unresolved'])
    assert 'census_acs1:2022' not in inputs['selected_parents']


def test_exact_august_parent_wins_over_another_2024_parent(local, tmp_path):
    spec, records, add, prepare = local
    for source in PRODUCTS:
        rec = add(source, 2024)
        spec['ranges'][source] = [2022, 2024]
        spec['accepted_august'][source] = {'artifact_id': rec['object_id'],
            'artifact_content_hash': rec['artifact_content_hash'], 'package_sha256': rec['package_sha256']}
    add('census_acs1', 2024, suffix='different')
    prepare()
    report, inputs = run(local, tmp_path)
    assert inputs['selected_parents']['census_acs1:2024'] == spec['accepted_august']['census_acs1']['artifact_id']
    assert any(n['code']=='duplicate_same_vintage_identities' for n in report['unresolved'])


def test_snapshots_require_existing_exact_receipts(local, tmp_path):
    spec, _, _, _ = local
    key = 'census_acs1:2023'
    value = acs_readiness.read_json(spec['evidence'][key])
    Path(spec['evidence'][key]).unlink()
    del spec['evidence'][key]
    dump(tmp_path/'snapshot.json', value['snapshot'])
    report, inputs = run(local, tmp_path)
    assert key not in inputs['evidence']
    assert any(n['code']=='retained_snapshot_missing_exact_omission_receipts' for n in report['unresolved'])
    dump(tmp_path/'omissions.json', value['omission_evidence'])
    report, inputs = run(local, tmp_path, 'with-receipts')
    # Exclude prior discovery outputs in real usage by choosing narrow roots.
    assert key in inputs['evidence']
    assert acs_readiness.read_json(inputs['evidence'][key])['omission_evidence'] == value['omission_evidence']


def test_conflicting_provider_evidence_is_unresolved(local, tmp_path):
    spec, _, _, _ = local
    value = acs_readiness.read_json(spec['evidence']['census_acs5:2023'])
    m = next(m for m in value['snapshot']['members'] if m['status']=='available')
    m['payload'][1][m['payload'][0].index('B01003_001E')] = '98765'
    dump(tmp_path/'conflicting-evidence.json', value)
    report, inputs = run(local, tmp_path)
    assert 'census_acs5:2023' not in inputs['evidence']
    assert any(n['code']=='conflicting_provider_evidence' for n in report['unresolved'])


def test_baseline_convention_and_ambiguity(local, tmp_path):
    fixture = Path('tests/fixtures/acs_readiness/annual-baseline.csv')
    (tmp_path/'macro-baseline.csv').write_bytes(fixture.read_bytes())
    _, inputs = run(local, tmp_path)
    assert inputs['baseline'] == str(tmp_path/'macro-baseline.csv')
    (tmp_path/'other').mkdir()
    (tmp_path/'other/macro-baseline.csv').write_bytes(fixture.read_bytes())
    report, inputs = run(local, tmp_path, 'ambiguous')
    assert inputs['baseline'] is None
    assert any(n['code']=='unresolved_baseline' for n in report['unresolved'])


def test_bounds_symlinks_and_external_outputs(local, tmp_path, monkeypatch):
    monkeypatch.setattr(discovery, 'MAX_FILES', 1)
    with pytest.raises(ValueError, match='file limit'):
        run(local, tmp_path)
    assert not (tmp_path/'discovery').exists()
    with pytest.raises(ValueError, match='outside the repository'):
        discovery.local_files([Path('.')], Path('.').resolve(),tmp_path/'outside')


def test_repeatable_discovery(local, tmp_path):
    report, inputs = run(local, tmp_path)
    first = {p.relative_to(tmp_path/'discovery'):p.read_bytes() for p in (tmp_path/'discovery').rglob('*') if p.is_file()}
    # Re-run at the same output path with identical source roots.
    import shutil
    shutil.rmtree(tmp_path/'discovery')
    report2, inputs2 = run(local, tmp_path)
    assert report == report2 and inputs == inputs2
    assert first == {p.relative_to(tmp_path/'discovery'):p.read_bytes() for p in (tmp_path/'discovery').rglob('*') if p.is_file()}


def test_retained_pin_requires_original_snapshot_bytes(local, tmp_path):
    from jobs.monthly_refresh.acs_monthly import snapshot_to_pin
    from core.source_artifacts.package import build_publication_package
    spec, records, _, prepare = local
    rec = records[0]
    snapshot = acs_readiness.read_json(spec['evidence']['census_acs1:2022'])['snapshot']
    snapshot_path = tmp_path/'snapshot.json'
    dump(snapshot_path, snapshot)
    pin, _ = snapshot_to_pin(cycle_id='fixture-2022', source_id='census_acs1', vintage=2022,
        snapshot=snapshot, path=snapshot_path, retrieved_at='2026-10-22T00:00:00Z')
    dump(tmp_path/'retained-pin.json', pin)
    artifact = tmp_path/'artifact-census_acs1-2022'
    manifest = acs_readiness.read_json(artifact/'manifest.json')
    manifest['raw_source_lineage'] = {'provider_pin': pin}
    dump(artifact/'manifest.json', manifest)
    built = build_publication_package(artifact, Path(spec['packages'][rec['object_id']]))
    rec['package_sha256'] = built['package_sha256']
    prepare()
    report, inputs = run(local, tmp_path)
    assert len(inputs['pins']) == 1
    assert inputs['pins'][0]['members']['snapshot'] == str(snapshot_path)
    assert not any(b['code']=='invalid_source_pin_evidence' for b in acs_readiness.evaluate(inputs,Path('.'))['blockers'])
    snapshot_path.unlink()
    report, inputs = run(local,tmp_path,'without-snapshot')
    assert not inputs['pins']
    assert any(n['code']=='pin_snapshot_bytes_missing' for n in report['unresolved'])


def test_invalid_baseline_schema_is_not_silently_selected(local, tmp_path):
    (tmp_path/'macro-baseline.csv').write_text('geo_id,score\ndc,1\n')
    report, inputs = run(local,tmp_path)
    assert inputs['baseline'] is None
    assert any(n['code']=='export_schema_unresolved' for n in report['unresolved'])


def test_symlink_and_scan_byte_limits(local, tmp_path, monkeypatch):
    spec, records, _, _ = local
    target = Path(spec['packages'][records[0]['object_id']])
    linked = tmp_path/'only-links'
    linked.mkdir()
    (linked/'package.tar').symlink_to(target)
    assert discovery.local_files([linked],Path('.').resolve(),tmp_path/'result') == []
    monkeypatch.setattr(discovery,'MAX_TOTAL',1)
    with pytest.raises(ValueError,match='byte limit'):
        run(local,tmp_path)
    assert not (tmp_path/'discovery').exists()


def test_repository_discovery_never_retrieves(tmp_path, monkeypatch):
    monkeypatch.setattr(socket.socket,'connect',lambda *args: pytest.fail('network access'))
    report = discovery.discover(Path('.'),[],tmp_path/'repository')
    inputs = acs_readiness.read_json(tmp_path/'repository/inputs.json')
    assert report['files_scanned'] == 0
    # Bind discovery to exact published cycles while products advance independently.
    expected = {}
    for path in Path('config/monthly_source_cycle_results').glob('acs_backfill__*/*.json'):
        result = acs_readiness.read_json(path)['result']
        if result['status'] == 'succeeded':
            year = result['provider_release_id'].rsplit(':', 1)[1]
            expected[f"{result['source_id']}:{year}"] = result['candidate_artifact_id']
    assert set(inputs['evidence']) == set(expected)
    expected.update({f'{source}:2024': item['artifact_id'] for source, item in inputs['accepted_august'].items()})
    assert inputs['selected_parents'] == expected
    assert Counter(p['artifact_id'] for p in report['packages']) == Counter(expected.values())
    acquisition = next(p for p in report['packages'] if p['artifact_id'] ==
        'src__census_acs5__2023-12__r1__4de4cec871ace0a1')
    assert acquisition['package_sha256'] == '4cc76ae8ca66e1e1d9cac272434147e1ee21a8110bee216d826058e67dcf83d8'
    assert acquisition['status'] == 'missing_local_package'
    assert acquisition['release_id'] == 435428291 and acquisition['asset_id'] == 713988353
    assert inputs['selected_parents']['census_acs5:2023'] == acquisition['artifact_id']
    evidence = acs_readiness.read_json(inputs['evidence']['census_acs5:2023'])
    assert evidence['source_id'] == 'census_acs5' and evidence['vintage'] == 2023
    assert Counter(row['classification'] for row in evidence['accounting']) == {
        'available': 438, 'provider_no_content': 8}
    assert len(evidence['omission_evidence']) == 4
    assert all(receipt['http_status'] == 204 for receipt in evidence['omission_evidence'])
    assert not inputs['packages']
    assert inputs['selected_parents']['census_acs1:2024'] == inputs['accepted_august']['census_acs1']['artifact_id']
    assert inputs['selected_parents']['census_acs5:2024'] == inputs['accepted_august']['census_acs5']['artifact_id']
    assert not (tmp_path/'repository/retrieved-packages').exists()


@pytest.fixture
def historical_pin(local, tmp_path):
    """A retained preflight and its exact package-bound historical pin."""
    from jobs.monthly_refresh.acs_monthly import snapshot_to_pin
    from sources.census_acs.historical import validate_snapshot
    from core.source_artifacts.package import build_publication_package
    spec, records, _, prepare = local
    source, year = 'census_acs1', 2023
    envelope = acs_readiness.read_json(spec['evidence'][f'{source}:{year}'])
    evidence = acs_readiness.read_json('config/acs_backfill_reviews/provider-acs1-2023.json')['2023']
    evidence.update(envelope)
    plan, excluded = discovery.geography_plan(Path('.'))
    evidence.update(validate_snapshot(source_id=source, vintage=year, snapshot=evidence['snapshot'],
        omissions=evidence['omission_evidence'], plan=plan, excluded=excluded))
    dump(Path(spec['evidence'][f'{source}:{year}']), evidence)
    raw = (json.dumps(evidence['snapshot'],sort_keys=True,separators=(',',':'))+'\n').encode()
    snapshot_path = tmp_path/'original-snapshot.json'
    snapshot_path.write_bytes(raw)
    pin, _ = snapshot_to_pin(cycle_id='August', source_id=source, vintage=year,
        snapshot=evidence['snapshot'], path=snapshot_path,
        retrieved_at='2026-10-22T00:00:00Z', historical_evidence=evidence)
    snapshot_path.unlink()
    rec = records[1]
    def bind(value):
        dump(tmp_path/'tracked-pin.json',value)
        artifact=tmp_path/'artifact-census_acs1-2023'
        manifest=acs_readiness.read_json(artifact/'manifest.json')
        manifest['raw_source_lineage']={'provider_pin':value}
        dump(artifact/'manifest.json',manifest)
        package=build_publication_package(artifact,Path(spec['packages'][rec['object_id']]))
        rec['package_sha256']=package['package_sha256']
        prepare()
    bind(pin)
    return spec, evidence, pin, raw, bind


def test_retained_evidence_recovers_exact_bytes_without_mutating_inputs(local, historical_pin, tmp_path):
    spec, evidence, pin, raw, _ = historical_pin
    originals={p:Path(p).read_bytes() for p in [*spec['packages'].values(),*spec['evidence'].values()]}
    report, inputs=run(local,tmp_path)
    assert len(inputs['pins'])==1
    member=Path(inputs['pins'][0]['members']['snapshot'])
    assert member.read_bytes()==raw
    assert member.stat().st_size==pin['members']['snapshot']['size_bytes']
    assert not [n for n in report['unresolved'] if n['code']=='pin_snapshot_bytes_missing']
    assert not [b for b in acs_readiness.evaluate(inputs,Path('.'))['blockers'] if b['code']=='invalid_source_pin_evidence']
    assert originals=={p:Path(p).read_bytes() for p in originals}


@pytest.mark.parametrize('defect',['incomplete','invalid','hash','size'])
def test_retained_evidence_fails_closed_and_deduplicates_missing(local,historical_pin,tmp_path,defect):
    from jobs.monthly_refresh.source_inputs import provider_pin
    spec,evidence,pin,raw,bind=historical_pin
    if defect=='incomplete':
        del evidence['omission_evidence']
    elif defect=='invalid':
        evidence['accounting']=[]
    else:
        pin=deepcopy(pin)
        if defect=='hash':
            pin['members']['snapshot']['sha256']='0'*64
        else:
            pin['members']['snapshot']['size_bytes']+=1
        pin=provider_pin(cycle_id=pin['cycle_id'],source_id=pin['source_id'],
            provider_release_id=pin['provider_release_id'],members=pin['members'])
        bind(pin)
    dump(Path(spec['evidence']['census_acs1:2023']),evidence)
    report,inputs=run(local,tmp_path)
    missing=[n for n in report['unresolved'] if n['code']=='pin_snapshot_bytes_missing']
    assert len(missing)==1
    assert len(missing[0]['origins'])==2
    assert missing[0]['snapshot_sha256']==pin['members']['snapshot']['sha256']
    assert not inputs['pins']
    assert not (tmp_path/'discovery/snapshots').exists()


def test_extensionless_snapshot_is_hashed_and_parsed(local,historical_pin,tmp_path):
    spec,evidence,pin,raw,_=historical_pin
    path=tmp_path/'snapshot'
    path.write_bytes(raw)
    report,inputs=run(local,tmp_path)
    assert inputs['pins'][0]['members']['snapshot']==str(path)
    assert not [n for n in report['unresolved'] if n['code']=='pin_snapshot_bytes_missing']


def test_cycle_specific_pin_identities_are_not_rebound(local,historical_pin,tmp_path):
    from jobs.monthly_refresh.source_inputs import provider_pin
    _,_,august,raw,_=historical_pin
    (tmp_path/'snapshot').write_bytes(raw)
    other=[]
    for cycle in ['July','September']:
        pin=provider_pin(cycle_id=cycle,source_id=august['source_id'],
            provider_release_id=august['provider_release_id'],members=deepcopy(august['members']))
        dump(tmp_path/f'{cycle}-pin.json',pin)
        other.append(pin['pin_id'])
    assert len(set([august['pin_id'],*other]))==3
    report,inputs=run(local,tmp_path)
    assert [acs_readiness.read_json(p['pin'])['pin_id'] for p in inputs['pins']]==[august['pin_id']]
    unbound=[n['pin_id'] for n in report['unresolved'] if n['code']=='pin_not_bound_to_verified_selected_package']
    assert set(other) <= set(unbound)
    assert august['pin_id'] not in unbound
