"""Build collision-protected Local ACS5 source transport packages offline."""
import argparse,json
from pathlib import Path
from regime.local_acs5_transport import stage


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('root','mapping','acceptance','evidence','binding','output'):p.add_argument('--'+name,type=Path,required=True)
    a=p.parse_args();print(json.dumps(stage(root=a.root,mapping=a.mapping,acceptance=a.acceptance,evidence=a.evidence,binding=a.binding,output=a.output),sort_keys=True,indent=2))
if __name__=='__main__':main()
