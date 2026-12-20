# Local L-C3 combined policy acceptance

L-C3 tests one experimental combination: LC2-P2 (MA12, Level/Short/Long 35/30/35 applied to sale price, PPSF and derive-first price-to-income) and LC2-I0 (MA9, 40/15/45 inventory). All other L-B1 feature definitions, weights, normalization, geography segmentation, eligibility, missingness, freshness, geometry, and Market Context remain unchanged. There is no parameter grid, forecasting, point-in-time reconstruction or automatic promotion.

The runner verifies the exact reviewed L-B1, L-C1 and L-C2 manifest identities and every recorded artifact hash; it also checks frozen R3, the ACS supplement, the approved mapping, geography acceptance, all 18 reference selections, bound configuration hashes, and the LC2-P2/I0 scenario registry and available feature-weight evidence. It constructs and validates the explicit feature transforms and windows from the existing registry. Controls A (L-B1) and B (L-C2 P2) come from verified persisted axis artifacts. The runner invokes the shared Local engine exactly once for C (the combined policy); no L-C1/L-C2 grid is rerun.

Candidate Demand is reconciled to persisted P2 and Supply to persisted I0 through August 31, 2026. Common-key numerical values must be exactly equal; no blanket tolerance is introduced. Axis-only keys are classified as evaluation-calendar differences only when the corresponding month is absent from the other run's reconstructed native-score calendar. On common-calendar dates, the absence of any earlier mature native metric for that axis is reported as a maturity gap. Any common-key discrepancy or remaining unmatched axis fails closed as an unresolved availability/maturity issue for investigation. A failure is not acceptance and must not be hidden by filling or treating unavailable values as zero. The comparison tables retain common and one-sided keys. The runner checks the frozen source panel and prohibits old-basis ACS scores crossing into 2021.

A/B, B/C and A/C comparisons retain 139 eligible ZIPs and the 18 original reference entries. Tables expose coverage, maturity, coordinates, classification, boundary proximity, transitions, calendar-consecutive persistence and movement; reference SVGs overlay A/B/C axes. A concise machine-produced summary reports common/new/lost coverage and label changes. Values are descriptive and not independently weighted evidence of forecasting quality. Review and approval remain human decisions.

The candidate is written as a new immutable experimental `RegimeArtifactStore` run with source identities, configuration hashes, Git and runtime identity, acceptance lineage, artifact hashes and elapsed-stage logging. The package contains only review tables, summary, reference charts and provenance; full candidate artifacts remain in the source run. Output paths are exclusive and must not already exist. A partial failed run is not accepted and is never overwritten.

## Mac-local execution

From a clean checkout of the tested PR head, with the project environment active:

```sh
PYTHONPATH=. python -m scripts.run_local_lc3 \
  --baseline artifacts/local_regime_lb1/runs/local_lb1_august_2026_r3_v1 \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --inventory artifacts/local_acs5_experimental/lacs2c_august_r3_v1/inventory.json \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --reference-manifest artifacts/local_regime_l0/diagnostics/lb06_august_2026_r3_v1/reference_market_manifest.csv \
  --lc1 artifacts/local_regime_lc1/reviews/lc1_august_2026_r3_v1 \
  --lc2 artifacts/local_regime_lc2/reviews/lc2_august_2026_r3_v1 \
  --artifact-root artifacts/local_regime_lc3/runs \
  --run-id local_lc3_august_2026_r3_v1

PYTHONPATH=. python -m scripts.package_local_lc3 \
  --run artifacts/local_regime_lc3/runs/local_lc3_august_2026_r3_v1 \
  --output artifacts/local_regime_lc3/local_lc3_august_2026_r3_v1_review.zip
```

Fixture results are not real-data acceptance. A real run requires the Mac-local reviewed inputs; any unexpected reconciliation or integrity failure requires investigation before review.
