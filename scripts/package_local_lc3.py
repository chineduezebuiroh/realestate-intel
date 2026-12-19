"""Create a compact, hash-verified review ZIP from a completed L-C3 run."""
from __future__ import annotations
import argparse,json,zipfile
from pathlib import Path
from regime.artifacts import RegimeArtifactStore
from regime.serving_input import sha256_file


def package(run,output):
    run=Path(run);output=Path(output)
    if output.exists():raise FileExistsError(output)
    if output.resolve().is_relative_to(run.resolve()):raise ValueError('archive cannot be inside immutable run')
    store=RegimeArtifactStore(run.parent);manifest=store.read_manifest(run.name);checks=store.verify_run(run.name)
    if manifest.get('status')!='complete' or checks.empty or not checks['exists'].all() or not checks['hash_matches'].all():raise ValueError('run integrity failure')
    extra=manifest.get('metadata',{}).get('extra_files',{})
    if not extra or any(Path(name).name!=name or not (run/name).is_file() or sha256_file(run/name)!=digest for name,digest in extra.items()):raise ValueError('review extra-file integrity failure')
    review_paths=sorted(p for p in run.glob('review_*.parquet'))
    names=['manifest.json',*[p.name for p in review_paths],*sorted(extra)]
    inventory={'source_run_manifest_sha256':sha256_file(run/'manifest.json'),'files':{name:sha256_file(run/name) for name in names},'scope':'review only; full candidate artifacts remain in immutable source run'}
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('xb') as raw,zipfile.ZipFile(raw,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=9) as z:
        for name in names:
            item=zipfile.ZipInfo(name,(1980,1,1,0,0,0));item.compress_type=zipfile.ZIP_DEFLATED;item.external_attr=0o100644<<16;z.writestr(item,(run/name).read_bytes())
        item=zipfile.ZipInfo('review_package_inventory.json',(1980,1,1,0,0,0));item.compress_type=zipfile.ZIP_DEFLATED;item.external_attr=0o100644<<16;z.writestr(item,json.dumps(inventory,sort_keys=True,indent=2)+'\n')
    return sha256_file(output)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run',required=True,type=Path);p.add_argument('--output',required=True,type=Path);a=p.parse_args();print('Review ZIP SHA-256:',package(a.run,a.output))
if __name__=='__main__':main()
