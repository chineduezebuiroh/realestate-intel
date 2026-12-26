# Shared visualization design contract

L-P3A (architecture assessment) and L-P3B (user-reviewed product design) are accepted. This contract governs subsequent delivery. The [roadmap](../regime_engine_roadmap.md) governs sequencing.

## Product and navigation

One briefing-first, discovery-enabled Macro/Local intelligence product retains artifact-first static publication. Separate adapters interpret independent analytical contracts and feed shared presentation components. Each model retains its own acceptance, execution and publication gates.

A distinct home workspace supports a configurable priority-market watchlist. Provide global geography search, explicit Macro/Local selection and persistent, collapsible geography navigation. Map and searchable catalog share one eligible universe. Keep every eligible market discoverable, including markets without a classification. Require verified geographic relationships for Macro-to-Local navigation. Offer dedicated and contextual comparison entry points. Show market counts across supported geography levels with explicit denominators, separating data coverage from regime classification at the reporting cutoff.

## Market briefing

Lead with the executive assessment, regime plane and historical trajectory. Group drivers by Demand and Supply. Progressively disclose Axis → Dimension → Metric → Feature → Source observation. Distinguish raw Level, Short and Long features from normalized features and composite scores. Show freshness, continuity, availability and provenance. Preserve observation and publication dates where available, model/configuration identities and reporting cutoffs. Show gaps, geography basis changes and restated history explicitly.

## Market context

Keep structural fundamentals separate from cyclical drivers and from supplementary activity and liquidity. Candidate fundamentals include population, household income and GDP. Candidate supplementary indicators include days on market, homes sold and months of supply. Require verified geography-specific observations. Never inherit parent geography values. A metric's level and growth transformations belong to its features, not separate canonical metrics. Structural feature definitions and horizons require separate analytical approval.

## Foundation boundary

The existing Macro site uses five Parquet tables and governed registries in an offline Python/Plotly build. Preserve its numerical resolver, national evidence rules and reconciliation. Local supplies 22 analytical and two reporting artifacts with persisted contributions. Use the complete eligible catalog, exact cutoff status, native ACS geography and effective weights. Through-cutoff stage coverage cannot substitute for current classification. Never carry a historical assignment into an unclassified month. Local history is full-snapshot restated.

From the repository root, construct `visualization.macro.MacroAdapter(run_path, month)` or `visualization.local.LocalAdapter(run_path, month)` with a complete selected immutable run directory and explicit YYYY-MM. Supply `expected_manifest` for an independently pinned digest. The caller selects an accepted run. Internal consistency checks alone do not establish acceptance. Use `market(geo_id, name)` for a governed Macro county or `market(geo_id)` for a Local catalog entry. The shared Market carries current state if available, observed assignment trajectory with gap markers, cutoff contributions, evidence and run context. Local evidence retains continuity segments and source lineage. The caller owns one adapter per build. Legacy manifest-free Macro previews remain outside the verified adapter contract.

## Reserved capabilities

Leave the structural–cyclical 2×2 opportunity discovery matrix, Structural Market Profile engine, Cross-Market Opportunity Intelligence, forecasting, as-published history, point-in-time reconstruction and change detection across accepted cycles for separately governed work. No methodology for these capabilities is approved here.

## L-P3C.1 offline acceptance

On a Mac at the reviewed commit, activate the project Python 3.11 environment with requirements and pytest installed. From the repository root, use the frozen [August Macro release](../audit/august_2026_macro_production_closeout.md) archive in the current directory, its already expanded run under `artifacts/regime/runs/`, and the reconciled [L-P1 control](local_regime_production_v1.md) under `artifacts/local_regime_production/runs/`. L-P2B records [24-artifact equivalence](../local_monthly_acceptance.md) to that control. Leave provider credentials unset.

```sh
export PYTHONPATH=.
python -m pytest -q tests/test_visualization_foundation.py tests/test_macro_reporting_month.py tests/test_macro_deployment_contract.py tests/test_local_production.py tests/test_local_monthly_offline.py
python scripts/smoke_tests/90_99/107_regime_visualization_mvp.py
python -m scripts.accept_visualization_august
python scripts/smoke_tests/100_109/108_macro_regime_static_deployment.py --run artifacts/regime/runs/macro_regime_production_202608_corrected_ec64d03c751e1117 --reporting-month 2026-08
```

Require zero exits. Record commit, input identities, elapsed times and output. The checker pins the Macro archive and embedded manifest and the Local control manifest, checks DC numerical parity, 139 eligible ZIPs, 109 current, 30 without current classification, 13,504 persisted assignments, exact cutoff score and contribution fidelity and unchanged input hashes. Smoke 108 renders twice into temporary directories. A missing package or mismatch blocks real-data acceptance. Never regenerate frozen inputs to satisfy this check.
