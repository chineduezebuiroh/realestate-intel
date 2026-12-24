#!/bin/sh
# Run from the repository root. All acquisitions use local fixture clients.
set -eu
unset CENSUS_API_KEY CENSUS_KEY GITHUB_TOKEN GH_TOKEN
python -m pytest -q \
  tests/test_local_acs5_successor.py tests/test_local_acs5_transport.py \
  tests/test_local_acs5_batch.py tests/test_local_acs5_experimental.py \
  tests/test_local_acs5_acceptance.py tests/test_governed_local_acs5.py \
  tests/test_local_monthly_offline.py tests/test_local_production.py \
  tests/test_promotion_inventory_compatibility.py tests/test_local_lb1.py
python -m scripts.smoke_tests.202_cohort_promotion
python -m scripts.smoke_tests.207_phase3_hosted_handoff_and_serving
