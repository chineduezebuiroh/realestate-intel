"""Materialize exact Local ACS5 source packages from a verified catalog offline."""
import argparse,json
from pathlib import Path
from core.source_artifacts.storage import LocalArtifactResolver
from regime.local_acs5_transport import materialize


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('stage','catalog','resolver-map','evidence-package','output'):p.add_argument('--'+name,type=Path,required=True)
    p.add_argument('--expected-stage-id',required=True);p.add_argument('--expected-binding-id',required=True)
    a=p.parse_args();resolver=LocalArtifactResolver({k:Path(v) for k,v in json.loads(a.resolver_map.read_text()).items()})
    print(json.dumps(materialize(stage_manifest=a.stage,expected_stage_id=a.expected_stage_id,expected_binding_id=a.expected_binding_id,catalog=json.loads(a.catalog.read_text()),resolver=resolver,evidence_package=a.evidence_package,output=a.output),sort_keys=True,indent=2))
if __name__=='__main__':main()
