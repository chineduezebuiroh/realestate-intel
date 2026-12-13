# Experimental Local Regime L-B0 v1

L-B0 is an experimental mechanical baseline, not a production promotion or a claim of analytical reliability. Demand is 100% Price (median sale price 50%, median price per square foot 50%). Supply is 100% Supply (active inventory 100%). The three metrics retain the copied production Price P6 and Inventory I4 feature definitions and the copied normalization registry. Missing feature and metric weights are renormalized by the shared engine. Local scoring uses aggregate (`property_type_id=all`) facts at ZIPs enabled for Redfin in the generated manifest. It does not broadcast county, metro, or national data. The current source is Redfin because these are the governed native observations available for this baseline, not a provider requirement.

Price-only Demand is a price-pressure proxy; inventory-only Supply is a listing-inventory proxy. Existing Macro geometry and labels are used solely for review. Calculability is not reliability. No minimum sales-volume or staleness threshold is introduced. A backward as-of metric may be carried forward and age is persisted. Original metric observation dates remain in aligned scores; data publication dates are not reconstructed.

The independent files under `config/local_lb0` are model-versioned and copied from production policies. The shared source registry and generated geography manifest remain ownership and eligibility authorities, and all are hashed into the run manifest. The immutable input database hash is required. `eligible_geographies`, `source_metrics`, `features`, `normalized_features`, `metric_scores`, `aligned_metric_scores`, `dimension_scores`, `axis_scores`, `coordinates`, `geometry`, and `regime_assignments` make attrition observable. The experimental runner invokes the shared scoring stages without Macro-specific review and contribution orchestration. Transaction Activity and Liquidity context are deferred: including them in the scored feature path requires separating non-axis membership and associated diagnostics, and the `months_supply` registry inconsistency remains unresolved. No disabled metric is activated.

## After review: run on the already materialized R3 database

Run from the repository root on macOS. Do not run until review is complete. The identity must be new; an existing run is rejected. This reads but does not change the database.

```sh
conda activate realestate-macro
PYTHONPATH=. python -m scripts.run_local_lb0 \
  --serving-db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --expected-serving-db-sha256 2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c \
  --run-id local_lb0_august_2026_r3_v1 \
  --artifact-root artifacts/local_regime_l0/runs
```

## Bounded post-run review

Use persisted parquet and `regime/diagnostics` / `regime/experiment_comparison.py` where their input contracts apply. Save detailed evidence separately under `artifacts/local_regime_l0/evidence/`, leaving the run immutable.

- Join the eligible geography list to source, feature, normalized, metric, dimension, coordinate, and assignment artifacts. Report distinct geographies and dates at each stage, first/last dates and gaps; this separates eligible, observed, mature, calculable and classified states.
- Report feature counts and `feature_weight_sum`, metric counts and `metric_weight_sum`, and axis counts and `dimension_weight_sum`; identify partial renormalization. Compare raw feature maturity with normalized feature maturity.
- Join the two Price metric scores by geography/date, calculate correlations and weighted contributions, and plot them alongside Demand. Treat correlation as descriptive, not a selection rule.
- Read `homes_sold` aggregate facts directly from the same verified input, without adding them to axes. Summarize sales distributions and associate low-volume observations with price histories; no volume threshold is imposed.
- Review trajectories, monthly coordinate changes and classification transitions; compare ZIP 20019 and 20020 with contrasting high- and low-volume, stable and sparse markets selected from evidence.
- Use `metric_date`, `evaluation_date`, and `metric_age_days` in aligned scores to report missingness, carried observations and age. Do not interpret observation dates as publication dates.

Run identities and configurations do not create point-in-time reconstruction. Property-type segmentation and neighborhood crosswalks remain deferred.
