"""Read accepted catalog objects and construct a verified Local monthly binding.

This command does not publish, activate, acquire provider data or score regimes.
"""
from __future__ import annotations
import argparse,json,os
from pathlib import Path
from core.source_artifacts.github_release import GitHubAPI,GitHubCatalogCAS,GitHubReleaseArtifactResolver
from regime.local_acs5_cycle import resolve_cycle


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--repository',required=True);p.add_argument('--catalog-path',required=True)
    p.add_argument('--branch',required=True);p.add_argument('--target-month',required=True)
    p.add_argument('--output',type=Path,required=True);p.add_argument('--transport-cache',type=Path,required=True)
    p.add_argument('--expected-serving-id',required=True)
    a=p.parse_args()
    if a.output.resolve().is_relative_to(a.transport_cache.resolve()) or a.transport_cache.resolve().is_relative_to(a.output.resolve()):
        raise ValueError('output and transport cache must not overlap')
    a.transport_cache.mkdir(parents=True,exist_ok=False)
    api=GitHubAPI(a.repository,os.environ.get('GITHUB_TOKEN',''),read_only=True)
    catalog,_=GitHubCatalogCAS(api,a.catalog_path,a.branch).read()
    resolver=GitHubReleaseArtifactResolver(catalog,api,a.transport_cache)
    print(json.dumps(resolve_cycle(expected_serving_id=a.expected_serving_id,catalog=catalog,resolver=resolver,target_month=a.target_month,output=a.output),sort_keys=True,indent=2))
if __name__=='__main__':main()
