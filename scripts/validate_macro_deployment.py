"""Validate explicit Macro Pages inputs, run integrity, and generated output."""
import argparse
import calendar
import hashlib
import json
import re
import tarfile
from pathlib import Path


def validate_inputs(run_id, reporting_month, release_tag, release_asset, release_sha256):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', run_id):
        raise ValueError('Invalid run_id')
    if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', reporting_month) or reporting_month[:4] == '0000':
        raise ValueError('Invalid reporting_month')
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*', release_tag) or '..' in release_tag or release_tag.endswith('.'):
        raise ValueError('Invalid release_tag')
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*\.tar\.gz', release_asset) or '..' in release_asset:
        raise ValueError('Invalid release_asset')
    if not re.fullmatch(r'[0-9a-f]{64}', release_sha256):
        raise ValueError('Invalid release_sha256')


def validate_archive(archive, run_id):
    with tarfile.open(archive, "r:gz") as bundle:
        members = bundle.getmembers()
        if not members:
            raise ValueError("Empty release archive")
        paths = {}
        for member in members:
            parts = Path(member.name).parts
            if (not parts or parts[0] != run_id or ".." in parts
                    or Path(member.name).is_absolute() or not (member.isfile() or member.isdir())):
                raise ValueError("Invalid release archive layout")
            if parts in paths:
                raise ValueError("Duplicate release archive path")
            paths[parts] = member.isdir()
        if paths.get((run_id,)) is not True:
            raise ValueError("Invalid release archive layout: missing top-level run directory")
        for parts in paths:
            for length in range(1, len(parts)):
                if paths.get(parts[:length]) is False:
                    raise ValueError("Invalid release archive layout: file is a parent directory")


def validate_run(root, run_id):
    from regime.artifacts import RegimeArtifactStore
    from visualization.regime_snapshot import REQUIRED_ARTIFACTS
    store = RegimeArtifactStore(root)
    manifest = store.read_manifest(run_id)
    artifacts = manifest.get('artifacts')
    if manifest.get('status') != 'complete' or not isinstance(artifacts, dict) or not artifacts:
        raise ValueError('Run manifest is incomplete')
    paths = [row.get('relative_path') for row in artifacts.values()]
    if any(not isinstance(p, str) or Path(p).is_absolute() or '..' in Path(p).parts for p in paths):
        raise ValueError('Invalid artifact path')
    if len(set(paths)) != len(paths) or not set(REQUIRED_ARTIFACTS).issubset(paths):
        raise ValueError('Required artifacts missing from manifest')
    result = store.verify_run(run_id)
    if len(result) != len(artifacts) or not result['exists'].all() or not result['hash_matches'].all():
        raise ValueError('Run artifact integrity verification failed')


def validate_site(site, run_id, month):
    manifest = json.loads((site / 'manifest.json').read_text())
    snapshot_path = 'counties/district_of_columbia_dc__county_snapshot.json'
    snapshot = json.loads((site / snapshot_path).read_text())
    year, mon = map(int, month.split('-'))
    cutoff = f'{month}-{calendar.monthrange(year, mon)[1]:02d}'
    if (manifest.get('source_run_id') != run_id or manifest.get('reporting_month') != month
            or snapshot.get('run_id') != run_id or snapshot.get('provenance', {}).get('source_run_id') != run_id
            or snapshot.get('as_of_date') != cutoff or snapshot.get('trajectory', {}).get('history_end') != cutoff):
        raise ValueError('Generated site identity or reporting month mismatch')
    entries = [row for row in manifest['outputs'] if row['path'] == snapshot_path]
    data = (site / snapshot_path).read_bytes()
    if len(entries) != 1 or entries[0]['sha256'] != hashlib.sha256(data).hexdigest() or entries[0]['size_bytes'] != len(data):
        raise ValueError('Generated snapshot does not match site manifest')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('check', choices=['inputs', 'archive', 'run', 'site'])
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--reporting-month', required=True)
    parser.add_argument('--release-tag', required=True)
    parser.add_argument('--release-asset', required=True)
    parser.add_argument('--release-sha256', required=True)
    parser.add_argument('--archive', type=Path)
    parser.add_argument('--root', type=Path, default=Path('artifacts/regime/runs'))
    parser.add_argument('--site', type=Path, default=Path('site'))
    args = parser.parse_args()
    validate_inputs(args.run_id, args.reporting_month, args.release_tag, args.release_asset, args.release_sha256)
    if args.check == 'archive':
        validate_archive(args.archive, args.run_id)
    elif args.check == 'run':
        validate_run(args.root, args.run_id)
    elif args.check == 'site':
        validate_site(args.site, args.run_id, args.reporting_month)


if __name__ == '__main__':
    main()
