# Local Regime production policy v1

L-P1 establishes the human-approved Local policy as a versioned governed configuration. Sale price, PPSF and derive-first price-to-income use MA12 Level/Short/Long weights 35/30/35; active inventory uses MA9 and 40/15/45. Short remains lag 3 and Long lag 12. All other L-B1 metric, dimension and axis weights, normalization, alignment, missingness, freshness, native geography segmentation and regime geometry remain unchanged. Population and household income remain Market Context outside both axes. No mortgage, parent, national, permit or property-type inheritance is introduced.

L-C3 `local_lc3_august_2026_r3_v1` was independently accepted at tested commit `620519e93a46ddb4dcbb0af01ca0307797dae932`, tree `7ad59c7e890dabe20c9dce1228b6041cdc6db564`. Its manifest SHA-256 is `ed4957f315a6aeb52d6875137fe1d04e48e787b29ccfa3ecbf587e1758d52384`, review ZIP SHA-256 `095eeaabc8924841ec0f2e62abdab5e46dd3fd3a525861a78b4e90dd1d079efc`, and policy SHA-256 `5e7fd9a2f641307130d913f68b66dc1f226e0925c1bb4a9c656a14159cdefad6`. Real-data acceptance exactly reconciled 13,626 Demand and 14,075 Supply keys. At the August cutoff the model produced 13,504 historical assignments, retained all 13,478 incumbent keys, added 26 and lost none. All 139 ZIPs remained eligible and 109 were classified. Human review accepted a responsiveness versus seasonality trade-off; it did not establish forecasting superiority.

`regime.local_engine` is the shared Local calculation and geography continuity implementation. `regime.local_production` requires explicit serving snapshot, supplement, mapping, geographic acceptance, configuration and reporting-month identities. It verifies the physical source receipts and artifacts and hashes inputs before and after scoring. The initial adapter uses the accepted historical ACS5 supplement contract; acquisition integration is a subsequent gate. A new reporting period may supply another explicitly hashed serving snapshot, while this adapter retains its governed supplement and mapping constraints. The entire verified input snapshot, including observations, omissions and ACS lineage after the selected reporting month, is scored. The reporting month selects the reporting date and cutoff-specific geography and maturity views; it never falls forward to a later evaluation. Metadata records both that date and the latest engine evaluation date. Full-snapshot historical scores are restated history: observation date is not publication date and output is not point-in-time reconstruction.

A `geography_status` artifact preserves every eligible ZIP, distinguishing classification at the reporting cutoff, historical classification through the cutoff and insufficient evidence. `coverage_by_cohort` remains the full-history maturity diagnostic; `reporting_coverage_by_cohort` is separately restricted to the selected cutoff. The output is a collision-protected immutable run separate from input artifacts. No catalog is advanced, data published or service deployed by this interface.

## Frozen August equivalence

After reviewing the draft PR, from a clean checkout of its tested commit with the project environment active, execute one production run. The run and reconciliation output directories must not exist. This is the sole real-data scoring execution needed for this gate; the second command is read-only against the two runs.

```sh
PYTHONPATH=. python -m scripts.run_local_production \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --serving-sha256 2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c \
  --inventory artifacts/local_acs5_experimental/lacs2c_august_r3_v1/inventory.json \
  --inventory-id aeb38a36e23e7d2f28ff873810bf659f0a86b02475024875025384521bed68fc \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --mapping-sha256 96d57c1fbf9713b368ca4e8b0c42b3d2d5c7fc493b1214bb3e0107b9e14ced0e \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --evidence-sha256 5045942af2c6224f28f63259841b5b3af8a16e447b13473a6bfc84bbd3a01aa3 \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --acceptance-sha256 b1a8c1738d96431c9a37582ddb2d3a1eef0336305b1448196b3b59b79be9758f \
  --acceptance-id 6556b9bd5ea3fccae42365cfa60f7e636e4580f24c6ea055c9c1c3e3d2129d8c \
  --config-id 569b2cc2aaf20af9fdb3791387dd93773b74e4d9a4a149ce35fa62063ceaaa26 \
  --reporting-month 2026-08 \
  --run-id local_production_august_2026_r3_v1 \
  --artifact-root artifacts/local_regime_production/runs

PYTHONPATH=. python -m scripts.reconcile_local_production \
  --production artifacts/local_regime_production/runs/local_production_august_2026_r3_v1 \
  --lc3 artifacts/local_regime_lc3/runs/local_lc3_august_2026_r3_v1 \
  --output artifacts/local_regime_production/reviews/lp1_august_2026_r3_v1
```

The reconciliation checks the pinned L-C3 manifest and policy, verifies both stores, compares every listed analytical artifact with exact keys, categories and numeric values across full persisted history, and separately records the August cutoff. The production `geography_status`, cutoff-specific `reporting_coverage_by_cohort` and run provenance are intentional additions. If any hash, schema, key or value differs, it fails rather than relaxing tolerances. A failed or partial run is not accepted. Fixture validation is not real-data acceptance.
