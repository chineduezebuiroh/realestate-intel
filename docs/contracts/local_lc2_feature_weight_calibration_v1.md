# Local L-C2 bounded feature-weight campaign

L-C2 is an experimental human review, not a policy promotion or an optimization exercise. L-B1 is immutable. L-C1 was independently reviewed: Price/Affordability MA12 remains the working baseline and MA9 a secondary comparison; Inventory MA9 is the leading challenger and MA12 remains the incumbent control; MA6 is deprioritized. No Macro decision is reopened. Macro decisions in `docs/decisions/affordability_production_policy.md` and `docs/decisions/supply_native_feature_policy.md`, and the sequential review and shared diagnostic principles in `docs/contracts/inventory_calibration_campaign_contract.md`, inform the design. County-specific builders and Macro axis weights are not used for ZIPs.

The closed grid uses Level/Short/Long weights:

| Family and window | Control | Challengers |
|---|---|---|
| Linked sale price, PPSF, price-to-income; MA12 | LC2-P0 35/20/45 | P1 35/10/55; P2 35/30/35; P3 25/20/55; P4 45/20/35 |
| Inventory; MA9 | LC2-I0 40/15/45 | I1 40/5/55; I2 40/25/35; I3 30/15/55; I4 50/15/35 |

Price/Affordability MA9/35/20/45 and Inventory MA12/40/15/45 are separate cross-window controls, not members of a window-by-weight grid. No other weights, transformations, ACS policies, smoothing, maturity, normalization, metric or axis weights, missingness, geometry or freshness change. All three linked Price/Affordability series use identical candidate weights. Features and normalized scores must match the same-window control exactly; the untouched axis must also match exactly. L-B1 is fully reconciled before candidates. L-C1 published feature, metric, axis and coordinate controls are reconciled exactly before candidates. The accepted L-C1 review manifest hash is an explicit input; verify this hash against the independently reviewed local evidence before running.

The L-C1 diagnostic primitives supply available-case and same-window matched-support evidence, per-market/pooled statistics and common/new/lost tables. Internal proxy labels make L-C1's three-way comparator operate on each candidate/control pair; exported scenario IDs use LC2 labels, while `comparison_index` identifies each paired review. Cross-window metric tables are separate. The August 31, 2026 cutoff and cutoff-anchored latest 36 months apply. Diagnostics split at missing calendar months and governed geography/income discontinuities. Outputs include features and normalized/weighted decomposition, contribution movements, correlations and cancellation, raw-cycle matched and unmatched turn receipts, distributional and market-level stability, scores, dimensions, axes, coordinates, major/minor labels and distance to boundaries. All 18 original reference records are preserved. Sales-volume quartiles are descriptive ranks, not exclusion rules; missing volume remains unclassified. Signed turn delays are descriptive and do not establish causality or publication-time reconstruction. Weights redistribute over available features using the existing scorer.

Treat volatility, turns, raw-cycle correlation, movement, and range as complementary evidence, never standalone optimization objectives. No automatic winner or composite objective is created. Separate human authorization is necessary for any later cross-window finalist validation.

## Mac-local execution

From a clean checkout of the tested PR head with the project environment active, first independently verify the accepted L-C1 review manifest hash. The following binds the local review bytes to this run; compare the printed hash with the independently reviewed identity before proceeding:

```sh
LC1_MANIFEST_SHA256=$(shasum -a 256 artifacts/local_regime_lc1/reviews/lc1_august_2026_r3_v1/manifest.json | awk '{print $1}')
printf '%s\n' "$LC1_MANIFEST_SHA256"
```

```sh
PYTHONPATH=. python -m scripts.run_local_lc2 \
  --baseline artifacts/local_regime_lb1/runs/local_lb1_august_2026_r3_v1 \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --inventory artifacts/local_acs5_experimental/lacs2c_august_r3_v1/inventory.json \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --reference-manifest artifacts/local_regime_l0/diagnostics/lb06_august_2026_r3_v1/reference_market_manifest.csv \
  --lc1 artifacts/local_regime_lc1/reviews/lc1_august_2026_r3_v1 \
  --lc1-manifest-sha256 "$LC1_MANIFEST_SHA256" \
  --output artifacts/local_regime_lc2/reviews/lc2_august_2026_r3_v1

PYTHONPATH=. python -m scripts.package_local_lc1 \
  --review artifacts/local_regime_lc2/reviews/lc2_august_2026_r3_v1 \
  --output artifacts/local_regime_lc2/lc2_august_2026_r3_v1.zip
```

Neither output path may exist. The existing deterministic packager validates all hashes. L-B1, L-C1 and source files are hashed before and after the review. The output manifest records their identities and runtime/configuration provenance. Fixture tests do not constitute real-data analysis.
