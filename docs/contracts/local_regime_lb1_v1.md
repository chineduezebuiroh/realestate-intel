# Experimental Local Regime L-B1 v1

L-B1 is a controlled baseline expansion for review, not a production promotion, calibration, or point-in-time reconstruction. It retains L-B0 Price and Supply policies and the shared engine's transforms, normalization, scoring, missing-weight renormalization and geometry. Its independent configuration gives Demand 70% Price and 30% Affordability, Price 50% sale price and 50% PPSF, Affordability 100% price-to-income, and Supply 100% active inventory. Population and household income form 50% each of non-axis Market Context. The existing Macro population/income feature rows are routed to ACS5 metric keys; their feature keys, transforms, annual windows and weights are otherwise unchanged. Existing derived-input freshness thresholds are evaluated and reported without suppression.

## Geography and missingness

The runner verifies the accepted archive, inventory, mapping, R3 and the exact reviewed geography acceptance file. It derives all 139 cohorts from that evidence and requires the approved mapping to match the verified 1,476 candidate pairs. No ZIP lists are hardcoded for segmentation. The 74 screen-pass markets share a disclosed 2010/2020 longitudinal history, but no 2010-basis income or score is carried into 2021. The history is retained for subsequent normalization once new-basis evidence is available. For the 29 boundary-discontinuity markets, population, income and price-to-income use separate pre-2021 and post-2020 internal identities, resetting feature transforms, moving averages, lags, rolling percentile maturity and metric alignment. Six newly matched and one discontinued market are bounded to their eligible geography basis; 29 unmatched markets remain eligible for Redfin-only scoring. Old-basis ACS scores cannot be aligned beyond 2020 in any cohort, and new-segment scores cannot be aligned backward. For screen-pass markets, price-to-income calendar features are also blocked between the transition and the first valid new-basis income; this gap can delay moving-average and normalization maturity. `basis_carry_forward_suppression` and `invalidation_windows` record the affected dates and gaps.

Provider-null, sentinel and no-content observations end the prior valid run for the affected ACS metric; income omissions also interrupt price-to-income. A valid later observation starts a new feature/normalization segment. Zero income ends a valid price-to-income interval, but remains an income source fact. Zero population remains a population source fact; undefined changes and non-finite ratios are unavailable. Redfin price, PPSF and inventory histories never inherit ACS segment boundaries. When a December price is absent, an internal null calendar anchor allows a real annual income update to enter the shared derivation calendar; the anchor cannot generate a price observation or ratio.

For every derived observation, source dates, source geographies and freshness status remain available. Observation dates are not publication dates. Geographic proxy overlap is a provisional land-area screen, not proof of population or boundary equivalence. No parent/national numeric inheritance, mortgage input, payment burden, permit intensity, new indicator, property-type segmentation, calibration or maturity relaxation is introduced.

## Collision-protected Mac execution

The files below are Mac-local; do not run this command before PR review. Run from a clean checkout of the reviewed implementation commit. The run ID is immutable and an existing directory is rejected. The input database, supplement files, mapping, evidence archive, acceptance file, config and runtime identities are hashed or checked; supplement files and key inputs are checked again after calculation. Output is separate from L-B0 and inputs.

```sh
PYTHONPATH=. python -m scripts.run_local_lb1 \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --inventory artifacts/local_acs5_experimental/lacs2c_august_r3_v1/inventory.json \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --run-id local_lb1_august_2026_r3_v1 \
  --artifact-root artifacts/local_regime_lb1/runs
```

The run preserves the full eligible list and records source observations, approved geography and invalidation lineage, features, normalized features, native and aligned metric scores, dimensions, axes, coordinates, regimes, stage coverage by cohort, freshness and effective feature/metric/dimension contributions. Missing feature, metric and dimension weights renormalize through the shared engine; sums and effective contributions expose partial coverage. All persisted artifact hashes are checked before the run is marked complete. This command reads but never rewrites L-B0, R3 or the supplement.

## Read-only comparison after execution

Set `LB06_SELECTION` to the existing L-B0.6 reference-market selection manifest; the diagnostic reads and hashes it but never changes it. It accepts a CSV with `geo_id` and `reference_role` (or `selection_group`/`group`/`category`), or JSON with distinct ZIP `geo_id` records and group labels. The saved L-B0.6 schema fields `requested_zip`, `reference_role`, `origin`, `selection_reason`, and `resolution_status` are preserved, including `core`, `core_candidate` and `stress_test` roles. If the existing manifest has another schema, adapt the reader only after inspecting that file; do not replace the selection. Set `LB0_RUN_ID` to the actual frozen L-B0 run ID. A new output directory is required.

```sh
PYTHONPATH=. python -m scripts.review_local_lb1 \
  --lb0-root artifacts/local_regime_l0/runs --lb0-id "$LB0_RUN_ID" \
  --lb1-root artifacts/local_regime_lb1/runs --lb1-id local_lb1_august_2026_r3_v1 \
  --reference-manifest "$LB06_SELECTION" \
  --output artifacts/local_regime_lb1/reviews/lb1_vs_lb0_august_2026
```

The report applies the explicit 2026-08-31 evaluation cutoff. It exports cohort coverage, native versus aligned coverage and metric age, freshness, feature/metric/dimension weights and contributions, Market Context profiles, coordinate and regime comparisons, consecutive-month transition frequency and persistence, and reference-market feature/score trajectories. Reference selection labels distinguish core from sparse stress groups when provided by the original manifest. Missing rows and immature components must be reported, not backfilled. The report is descriptive and is not evidence of point-in-time reconstruction or causal, investment, or calibration claims.

## Accepted L-B1 closeout

PR #326 merged at `66ec53af`; tested tree `47b970a9b1761a8d192f1daf3cb812bcde8ed10d`. The accepted experimental run `local_lb1_august_2026_r3_v1` retained 139 eligible ZIPs, classified 109, and shared 13,478 regime assignments with L-B0. All 39,748 native Redfin metric scores and 13,645 Supply-axis observations were exactly preserved. For never-matched ACS markets, the maximum stored Demand delta was approximately 1.11e-16 from floating-point rounding, with no changed regime labels. August coverage was 96 classified markets with Affordability and 74 with Market Context. These independently reviewed results do not imply point-in-time reconstruction. L-C1 is the next bounded Local window review; no Macro calibration decision is reopened.
