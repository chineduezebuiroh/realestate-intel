# Local L-C1 bounded MA-window campaign

L-C1 is an experimental, human-reviewed Local ZIP campaign, not a production promotion, point-in-time reconstruction, forecasting exercise, automatic recommendation, or reopening of Macro calibration. The immutable incumbent is the accepted `local_lb1_august_2026_r3_v1`. The exact source identities, geography and normalization contracts remain those in its manifest.

## Candidate contract

The grid is closed and evaluated as two independent families. Linked Price/Affordability applies MA6, MA9 or MA12 to median sale price, median PPSF and derive-first price-to-income together, retaining the existing 35/20/45 Level/Short/Long weights. Inventory applies the same three alternatives only to active inventory, retaining 40/15/45. No window/weight Cartesian grid is built. Population and income feature policies, Local metric and axis weights, normalization, freshness, as-of mechanics, missingness, geography, geometry and labels remain unchanged. Short and Long remain calendar lag 3 and lag 12, with existing calendar moving-average coverage and maturity rules.

The campaign copies L-B1 configuration in memory and calls `regime.local_lb1.calculate` for each challenger, including the accepted source/geography segmentation and provider omission windows. It uses the shared production feature/normalization/scoring engine and Macro diagnostic turning-point and SVG primitives. It deliberately does **not** invoke the county-scoped Macro `price_final_ma_calibration.build`, `supply_final_ma_calibration.build`, or the county campaign adapter; their county filters and Macro weights are inappropriate for ZIPs. The inventory campaign contract's immutable inputs, candidate separation, review and human-decision principles apply, but no second production promotion system is created.

All non-target native feature, normalized and metric scores must match the incumbent exactly. Price/Affordability challengers reuse the incumbent Supply axis and its evaluation keys; Inventory challengers reuse the incumbent Demand axis and its keys. The affected axis and coordinates/geometry are reconstructed through the shared Local scorer. This explicit isolation prevents a newly available challenger date from creating a spurious observation on the opposite axis. Market Context is unchanged and excluded from both axes.

Before any challenger is admitted, the accepted MA12 is reconstructed from the verified R3 database, accepted 14-vintage supplement, approved mapping, geography acceptance and current bound L-B1 config. It is reconciled with persisted L-B1 source, geography/omission lineage, features, normalized features, native and aligned metrics, dimensions, axes, coordinates, geometry and regimes. Key, coverage, missingness and nonnumeric values must match. Numeric values are reported as exactly equal or floating-point-only differences with maximum absolute delta; the explicit fail-closed absolute bound is 1e-12 with zero relative tolerance. This is an integrity allowance, not an analytical performance threshold. The incumbent is never overwritten.

## Evidence and interpretation

The existing 18-row L-B0.6 reference manifest is read and hashed as-is, preserving `geo_id`, `requested_zip`, `reference_role`, `origin`, `selection_reason` and `resolution_status`. Core, core-candidate and stress-test roles remain distinct. Every eligible ZIP is retained. Outputs cover raw and transformed feature anatomy, Level/Short/Long contributions, maturity/coverage attrition, market-level and equal-market-median statistics, volatility, calendar-month seasonality, reversals, 2/3-month whipsaws, feature and dimension cancellation/correlation, aligned score ages, source sales-volume observations, coordinate/regime chronology, consecutive-month persistence and transition frequency, and common/new/lost comparison keys. A gap, missing score, age or sparse transaction history is reported descriptively; no arbitrary reliability exclusion is imposed.

The raw-cycle reference is the oriented, unsmoothed, exact-calendar 12-month percentage change of each canonical input, with zero denominators missing. Price-to-income uses the negative Affordability direction; comparisons do not cross a material 2021 geography discontinuity or a recorded invalid income interval. Macro turning detection uses persistence two, its established fixed/adaptive prominence and matching within three calendar months. Correlation and turning-point delays are descriptive; score and raw-cycle scales differ. Full history, 2022 onward and latest 36 months are reported with a 2026-08-31 ceiling. Pooled summaries are medians of per-market statistics, not pooled observation rows. The review includes per-reference-market and equal-market-median SVGs using the existing Macro rendering primitive, plus raw-cycle overlays and feature contribution charts. No numerical rule selects a winner.

## Mac-local campaign and package commands

The exact L-B1 inputs and selection manifest are Mac-local. After reviewing the draft PR, from a clean checkout of the tested commit and with the project environment active:

```sh
PYTHONPATH=. python -m scripts.run_local_lc1 \
  --baseline artifacts/local_regime_lb1/runs/local_lb1_august_2026_r3_v1 \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --inventory artifacts/local_acs5_experimental/lacs2c_august_r3_v1/inventory.json \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --reference-manifest artifacts/local_regime_l0/diagnostics/lb06_august_2026_r3_v1/reference_market_manifest.csv \
  --output artifacts/local_regime_lc1/reviews/lc1_august_2026_r3_v1
```

The output directory must not already exist and must be outside all input runs. Input files, reference selection, R3, supplement and L-B1 artifact hashes are checked before/after; no input is modified. Output includes an immutable hash inventory and runtime/configuration/input provenance. A failed or partial directory is not an accepted review and is never overwritten. Pack completed evidence separately:

```sh
PYTHONPATH=. python -m scripts.package_local_lc1 \
  --review artifacts/local_regime_lc1/reviews/lc1_august_2026_r3_v1 \
  --output artifacts/local_regime_lc1/lc1_august_2026_r3_v1.zip
```

The archive must not already exist; the packager checks all review hashes and uses deterministic ZIP member metadata. Fixture tests are not real-data results. Review responsiveness, stability and coverage jointly, inspect missingness and cohort/reference evidence, and make any subsequent decision separately. The deferred Demand-axis dynamic-range investigation is not this campaign.

### Matched-support comparison

Available-case diagnostics remain descriptive and retain new and lost observations. Matched diagnostics use the intersection of valid metric-score geography, metric and calendar-month keys across MA6, MA9 and MA12 within each family. Raw-cycle correlation and turning comparisons further require a valid raw-cycle observation. Market statistics, paired challenger-minus-MA12 differences, medians across markets, valid-market counts and observation counts are reported separately. Matched-support reference-market and monthly median charts accompany the available-case charts. The latest 36-month period is anchored to the August 31, 2026 cutoff, which also applies to coverage and maturity tables; full incumbent reconciliation remains unfiltered. Event calculations split at missing months and governed price-to-income continuity breaks; gaps do not represent consecutive months. These comparisons do not select a winner.
