"""Hash-check and package an immutable L-C1 review without overwriting."""
from __future__ import annotations
import argparse,json,zipfile
from pathlib import Path
from regime.serving_input import sha256_file


def package(source: Path, output: Path):
    if output.exists():raise FileExistsError(output)
    info=json.loads((source/'manifest.json').read_text());files=info['outputs']
    if set(p.name for p in source.iterdir() if p.is_file())!=set(files)|{'manifest.json'} or any(sha256_file(source/name)!=digest for name,digest in files.items()):raise ValueError('L-C1 output integrity mismatch')
    output.parent.mkdir(parents=True,exist_ok=True)
    with output.open('xb') as raw,zipfile.ZipFile(raw,'w',compression=zipfile.ZIP_DEFLATED,compresslevel=9) as z:
        for name in sorted([*files,'manifest.json']):
            item=zipfile.ZipInfo(name,date_time=(1980,1,1,0,0,0));item.compress_type=zipfile.ZIP_DEFLATED;item.external_attr=0o100644<<16
            z.writestr(item,(source/name).read_bytes())
    return sha256_file(output)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--review',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args();print('Evidence ZIP SHA256:',package(a.review,a.output))
if __name__=='__main__':main()
