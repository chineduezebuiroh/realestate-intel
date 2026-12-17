"""Run the experimental Local L-B1 baseline on explicit immutable inputs."""
import argparse
from regime.local_lb1 import run


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('serving-db','inventory','mapping','evidence','acceptance','run-id','artifact-root'):p.add_argument('--'+name,required=True)
    a=p.parse_args();result=run(db_path=a.serving_db,inventory_path=a.inventory,mapping_path=a.mapping,evidence_path=a.evidence,acceptance_path=a.acceptance,run_id=a.run_id,artifact_root=a.artifact_root)
    print(f"{result['run_id']}: {result['status']}")
if __name__=='__main__':main()
