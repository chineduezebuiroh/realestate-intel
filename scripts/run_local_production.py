"""Run an explicitly bound Local production model without catalog publication."""
import argparse
from regime.local_production import run_offline as run


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--offline', action='store_true', required=True)
    for name in ('serving-db','serving-sha256','inventory','inventory-id','mapping','mapping-sha256','evidence','evidence-sha256','acceptance','acceptance-sha256','acceptance-id','config-id','reporting-month','run-id','artifact-root'):p.add_argument('--'+name,required=True)
    p.add_argument('--input-binding');a=p.parse_args();result=run(db_path=a.serving_db,db_sha256=a.serving_sha256,inventory_path=a.inventory,inventory_id=a.inventory_id,mapping_path=a.mapping,mapping_sha256=a.mapping_sha256,evidence_path=a.evidence,evidence_sha256=a.evidence_sha256,acceptance_path=a.acceptance,acceptance_sha256=a.acceptance_sha256,acceptance_id=a.acceptance_id,expected_config_id=a.config_id,reporting_month=a.reporting_month,run_id=a.run_id,artifact_root=a.artifact_root,input_binding_path=a.input_binding)
    print('Offline reproduction complete:',result['run_id'])
if __name__=='__main__':main()
