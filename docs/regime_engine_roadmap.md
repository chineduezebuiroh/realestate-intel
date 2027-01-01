# Regime Engine Roadmap

# Section 1 - Purpose

This document serves as the canonical development roadmap for the Real Estate Intel Regime Engine.

It records the major implementation phases, architectural milestones, significant design decisions, and future development priorities that have shaped the platform.

Unlike the phase decision documents, which describe individual implementation efforts, this roadmap provides a continuous view of the project's evolution from initial concept through future planned capabilities.

This document should be updated as major phases are completed, priorities shift, or new long-term objectives are established.

---

# Section 2 - Guiding Philosophy

Development of the Regime Engine follows an incremental, evidence-driven methodology.

Major engineering efforts proceed through a consistent lifecycle:

1. Design the engineering contract.
2. Implement deterministic infrastructure.
3. Validate implementation through targeted diagnostics.
4. Freeze stable behavior.
5. Extend the platform from a stable foundation.

The objective is to continually reduce architectural uncertainty while preserving reproducibility, explainability, and engineering discipline.

Large architectural changes should build upon previously stabilized components rather than introducing multiple interacting uncertainties simultaneously.

---

# Current development sequence (December 2026)

This section governs current priorities. Earlier phase descriptions and sequences below are historical records, not current instructions; their still-relevant items remain candidates for future work. Frozen Macro policies and their governed revisit triggers remain in the ADRs.

1. **August Macro production closeout:** operationally complete; close upon acceptance of the [documentation closeout](audit/august_2026_macro_production_closeout.md). The separate [August data refresh closeout](audit/august_2026_production_refresh_closeout.md) remains authoritative for its own boundary.
2. **Governed refresh readiness** is active. The founder approved the [R0–R5 sequence](#governed-refresh-sequence) with frozen August R3 controls and unchanged v0.2 methodology. Only R0 and offline R1A engineering are authorized here.
3. **Shared historical restatement and point-in-time integrity:** support restated and as-published trajectories, reconstruction where historical vintages permit, restatement attribution, initialization and window stability, and source revision monitoring.
4. **Shared engine hardening and historical validation:** address confidence and coverage policies, initialization stability, calibration, historical backtesting, transition effectiveness, runtime reproducibility, and shared validation and diagnostics.
5. **Macro and Local forecasting:** begin after relevant historical integrity and validation prerequisites are established; parallel development is permitted where justified.
6. **Ongoing production operations:** governed refresh automation, health monitoring, artifact lifecycle and retention, deployment maintenance, and product enhancements continue alongside the sequenced development work.

Existing future items remain in scope without a new priority decision: CBSA/metro expansion and labor-source correctness, geography aggregation and inheritance, cadence-aware freshness and visualization refinements, explainability and trace tooling, BPS visual review, row-order invariance, capital flow and cross-market intelligence, and advanced market-balance and market-profile intelligence. Completed calibration campaigns remain closed under their decisions; unresolved items are tracked in the [deferred debt register](audit/august_2026_macro_production_closeout.md#deferred-technical-debt).

---

# Section 3 - Development Timeline

## Phase A — Foundation

*Summary to be completed.*

---

## Phase B — Indicator Framework

Established the indicator taxonomy, engineering framework, and supporting documentation that defined the project's initial analytical foundation.

See:
- `docs/B1_Indicator_Taxonomy/`
- `docs/B2_Indicator_Engineering/`

---

## Phase C — Regime Engine Foundation

Established the deterministic engineering framework supporting the Regime Engine, including:

- artifact contracts
- feature identity
- selector framework
- as-of alignment
- normalization
- dimension scoring
- production reproducibility

Supporting design documentation:

- `docs/C1_Regime_Philosophy/`
- `docs/C2_Regime_States/`
- `docs/C3_Macro_Regime_Scoring/`

---

## Phase D — Analytical Refinement and Production Calibration

Shifted development emphasis from infrastructure construction toward empirical evaluation, production-policy integration, and county-level methodology calibration.

Major completed efforts include:

- smoothing experimentation infrastructure;
- linked Price/Affordability recalculation;
- labor and Demand diagnostics;
- contribution and cancellation analysis;
- immutable production-run comparison;
- coordinate and regime-movement review;
- transition-stability diagnostics;
- production-review visualization.
- Demand-dimension production engineering freeze synthesizing Labor, GDP, ACS,
  contribution, cancellation, and weighting diagnostics.

Current Phase D work is organized around four calibration groups:

1. review-tooling improvements;
2. Inventory and Supply-axis calibration;
3. completed Price feature-weight and final-MA calibration (MA12/P6 promoted);
4. deferred CBSA labor-source correctness review.

Detailed implementation history is recorded in the corresponding Phase D decision documents and persisted comparison artifacts.

---

## Affordability closure and Supply sequence (2026-08-16)

Affordability calibration is **CLOSED** at shared MA12/P4 (35/20/45) for
`price_to_income` and `payment_burden`. Supply is next. Capital Markets is
intentionally deferred until native Supply metrics are calibrated because Capital
Markets is shared across Demand and Supply.

After Supply feature anatomy and feature calibration, a future bounded Supply
metric-weight experiment is planned but must not run before that evidence exists.
Its provisional candidate grid is:

| Policy | Inventory | Permit Activity | Permit Intensity |
|---|---:|---:|---:|
| S0 | 0.60 | 0.20 | 0.20 |
| S1 | 0.60 | 0.25 | 0.15 |
| S2 | 0.60 | 0.30 | 0.10 |
| S3 | 0.55 | 0.30 | 0.15 |
| S4 | 0.60 | 0.35 | 0.05 |
| S5 | 0.55 | 0.35 | 0.10 |
| S6 | 0.55 | 0.40 | 0.05 |
| S7 | 0.50 | 0.45 | 0.05 |

S6 relaxes Inventory while holding Permit Intensity at the 5% floor. S7 is the
extreme boundary stress: it tests whether Inventory and Permit Activity can
approach parity when Permit Intensity is nearly removed.

The S0-S7 grid remains **PROVISIONAL** pending, in order:

1. Supply Phase 1 feature anatomy;
2. Supply feature-weight calibration; and
3. detector health/calibration, if required.

It is not authorization to execute or promote any scenario. Supply production
weights and the existing Supply freeze/promotion record remain unchanged.

---

## Native Supply feature-policy closure (2026-08-17)

The human-approved production policies are Active Inventory MA12/I4 (40/15/45), Permit Activity MA12/A2 (75/10/15 with the governed lag-6 Short preserved), and Permit Intensity MA12/N4 (40/15/45). Phase 1 anatomy and evidence repairs, Phase 2 feature-weight calibration and correlation hardening, and the final I4/N4 MA check form the closed evidence sequence. MA9/I4 and MA9/N4 did not establish a material structural advantage over MA12 sufficient to offset stability costs.

ADR-011 subsequently closed Supply metric-weight calibration and the Supply dimension. Human-selected S8 is production at 65/30/5; Active Inventory remains MA12/I4, Permit Activity MA12/A2 with governed lag-6 Short, and Permit Intensity MA12/N4. The bounded S0–S9 evidence is preserved, no automated winner was used, and Supply is frozen unless a governed revisit trigger occurs. Capital Markets was unchanged and becomes the next active workstream, beginning with an inventory of its existing production policy to determine confirmation/revalidation versus bounded recalibration.

## Supply calibration closure (2026-08-17)

The bounded S0-S9 metric-weight campaign is closed by ADR-011. The human-selected production policy is S8: Active Inventory 65%, Permit Activity 30%, and Permit Intensity 5%. Together with MA12/I4 (40/15/45), MA12/A2 (75/10/15, governed lag-6 Short), and MA12/N4 (40/15/45), this fully calibrates and freezes Supply. S0, S2, S4, S9, and the full evidence sequence remain preserved as superseded history. No 75% Inventory scenario was tested or warranted. Capital Markets was unchanged and is next for a production-policy inventory followed by a decision between confirmation/revalidation and bounded recalibration.

## Phase E — Future Vision

Planned future work includes:

- Macro Regime confidence framework;
- historical backtesting;
- forecast regime generation;
- Local Regime Engine development;
- automated regime-health monitoring;
- explainability and trace tooling;
- geographic expansion after source and mapping contracts are validated;
- advanced market-balance and market-profile intelligence.

---

# Section 4 - Historical Status

The deterministic Macro Regime Engine is operational through persisted regime assignment.

Completed production infrastructure includes:

- canonical metric and derived-metric resolution;
- feature engineering and normalization;
- metric, dimension, and axis scoring;
- coordinate and geometry calculation;
- major and minor regime assignment;
- immutable artifact-driven production runs;
- manifests, configuration hashes, and lineage artifacts;
- baseline-versus-candidate production comparison;
- chronological, contribution, cancellation, transition-stability, and visual review tooling.

The linked MA12 Price/Affordability policy has been integrated and evaluated in a production candidate. The candidate improved Demand-axis coherence and transition stability across many geographies while leaving the Supply axis exactly isolated.

The project is now in county-level production calibration. Remaining work is focused on improving the quality and interpretability of the existing engine, not rebuilding its core infrastructure.

---

# Section 5 - Historical Development Priorities

Demand architecture calibration is complete. The human-selected production
policy is LF-IN, calendar MA9 LAUS construction, B3 40/15/45 LAUS feature weights,
Labor-only numeric Demand, and non-axis Market Context. No further Demand model-selection
experiment is pending.

The next workstream returns to the previously started **Macro Regime
Visualization MVP**. Subsequent direction remains:

1. Complete Macro Regime Visualization MVP.
2. Expand regime geography to CBSA / metro.
3. Develop the local-regime layer.
4. Continue toward regime-informed forecasting integration.

Visualization Phase 2 establishes the static publication boundary: an explicit
immutable production run is rendered into a transient `site/` Pages artifact,
with a checksum-verified governed release bundle as the clean-checkout handoff.
It does not refresh data, rerun production, or change visualization semantics.

The v0.2 visualization refinement should replace the single maximum-age
headline with governed-cadence freshness: monthly/cyclical evidence freshness
separate from annual/structural evidence vintage (and other materially distinct
cadences only when supported by persisted membership metadata). It should also
make drivers more decision-oriented, reduce the diagnostic-report feel, keep
forensic metric drilldowns secondary, and improve hierarchy and readability
without weakening transparency. This is a roadmap item, not part of v0.1.x.


At that stage work was sequenced as follows:

1. Improve production-review tooling.
   - Make Washington, DC county a mandatory review geography.
   - Prioritize county geographies in targeted reviews.
   - Add combined Demand, Supply, major-regime, minor-regime, and micro-transition chronology views.
   - Split full-history and recent-period Demand-delta heatmaps.

2. Calibrate Inventory and the Supply axis.
   - Macro Phase 8c v1 geography scope is county only. A future macro extension
     may add `cbsa_metro`; ZIP geography remains reserved for future local-regime
     campaigns and is not globally invalid.
   - The Phase 8c campaign foundation is implemented for typed contracts,
     structural-candidate validation, and fixture Review Platform packaging;
     the analytical campaign and promotion decision remain incomplete.
   - Evaluate structural smoothing alternatives for active inventory.
   - Phase 8c Slice 2 now supplies descriptive foundation evidence; Slice 3
     converts that evidence into configuration-controlled eligibility, normalized
     scoring, deterministic ranking, and an advisory recommendation. Warmup is a
     scored coverage tradeoff rather than an automatic failure. Authoritative
     scoring reuses the in-memory Phase A evidence and does not repeat challenger
     normalization; human-reviewed promotion remains a subsequent slice.
   - Phase 8c Slice 4 packages the supplied Phase A evidence and Slice 3 scores
     into a hashed, downloadable human-review directory and ZIP. Static score,
     seasonality, overlay, transition, volatility, sign-flip, and correlation
     figures are advisory only; promotion remains blocked pending human review.
   - Reassess level, short, and long feature weighting.
   - Measure seasonality, volatility, sign flips, shock timing, and regime transitions.
   - Preserve genuine structural responsiveness while reducing unnecessary jaggedness.
   - Campaigns govern primary decomposition axes separately from supporting
     coordinate/regime axes. Inventory strictly decomposes Supply while consuming
     persisted Supply and Demand for geometry. Historical county and CBSA Demand
     scores do not consistently rebuild from the current dimension configuration;
     the likely cause remains a configuration/provenance mismatch until resolved.
     Demand-axis decomposition is therefore a fail-closed prerequisite for a future
     Price/Affordability or other Demand-primary campaign, not evidence that Demand
     is globally invalid.

3. Calibrate Price feature weights.
   - Hold the linked MA12 observation policy constant.
   - Test whether the current short-feature weight contributes to the unusually broad Price-score distribution.
   - Measure downstream Affordability, Demand-axis, cancellation, and regime effects.

4. Audit CBSA labor-source correctness.
   - Verify LAUS and CES availability, source precedence, registry eligibility, and join behavior.
   - Explain the observed CBSA Demand behavior before using CBSA results for model calibration.

5. Continue formalizing architecture and production decisions through ADRs.

The emphasis remains on isolated, evidence-driven changes rather than broad feature expansion.

---

# Section 6 - Future Roadmap

## Local L-B1 closeout and next gate

PR #326 merged at `66ec53af` after testing tree `47b970a9b1761a8d192f1daf3cb812bcde8ed10d`. The accepted experimental run `local_lb1_august_2026_r3_v1` retained 139 eligible ZIPs and classified 109; 13,478 regime assignments shared keys with L-B0. It exactly preserved 39,748 native Redfin metric scores and 13,645 Supply-axis observations. Never-matched ACS markets showed only floating-point rounding differences (maximum stored Demand delta approximately 1.11e-16), with no changed regime labels. At the August cutoff, 96 classified markets had Affordability and 74 had Market Context. These results close the baseline review and do not establish point-in-time reconstruction.

L-C1 is closed after successful execution on frozen August R3 inputs, with exact incumbent reconstruction across 15 stages and exact opposite-axis invariance. The human-reviewed disposition retains Price/Affordability MA12 as the working baseline, with MA9 secondary; advances Inventory MA9 as leading challenger while retaining MA12 as control; and deprioritizes MA6. No production scoring policy was promoted. L-C2 evaluates the bounded, separately scoped Local feature-weight families using those fixed windows and matched-support reviews. Any subsequent cross-window validation of weight finalists needs separate human review. Macro calibration remains closed.

L-C3 is accepted and closes Local analytical calibration for this development milestone. Its frozen August R3 run `local_lc3_august_2026_r3_v1` exactly reconciled 13,626 Demand and 14,075 Supply keys, retained all 13,478 incumbent assignments, added 26 and lost none, and preserved 139 eligible ZIPs with 109 classified. The approved Local policy uses MA12 and 35/30/35 for sale price, PPSF and price-to-income, and MA9 and 40/15/45 for inventory; Market Context remains outside the axes. The review accepted a responsiveness versus seasonality trade-off, not validated forecasting superiority. L-P1 integrates this policy without changing Macro policy; production acquisition integration remains a subsequent gate.

L-P1 is accepted: `local_production_august_2026_r3_v1` exactly reconciled with L-C3 across 22 analytical artifacts, including 13,504 regime assignments. Its manifest SHA-256 is `d5205c45f5a891840218b43d79454e8db1b59157e151c15a692a23d0636f55d6`, tested tree `a53d5a240651736e15c49481d0872171927e467d`, and configuration identity `569b2cc2aaf20af9fdb3791387dd93773b74e4d9a4a149ce35fa62063ceaaa26`.

### L-P2A accepted on Mac

Commit `dd9009523694e54947ab061bf4054e4a81c82cb8`, tree `1995d0b424978c8dd635e37733287987f42aebc1`, reconciled exactly to L-P1 across 139 eligible ZIPs, 14 ACS5 artifacts (2011–2024), 2,897 physical observations, 55 governed omissions and 23 acquisition receipts. Offline registration, activation and materialization passed for `local_acs5_supplement__2b89e1105f8be1f7b9cf262366de5efd05abbb5e55a588e58559d78b3e29a343`, package SHA-256 `d5b456e26f4ee285995b482557acdb825e69018ce5f88f343ba0250ab4e072ce`.

### L-P2B implemented and accepted offline on Mac

The monthly Local stage resolves the accepted annual ACS5 aggregate and the exact serving snapshot for the requested cycle. It verifies a serving-specific binding before scoring. [August R3 real-data acceptance](local_monthly_acceptance.md#august-r3-real-data-acceptance) matched L-P1 exactly across 22 analytical and two reporting artifacts.

Hosted publication, production pointer activation and hosted execution remain outstanding. Each requires separate review and authorization. Hosted Local execution remains disabled by default.

### L-P2C implemented and accepted offline on Mac

[Annual succession](local_acs5_succession.md) extends the existing preflight and preserves the accepted inventory `aeb38a36e23e7d2f28ff873810bf659f0a86b02475024875025384521bed68fc`. Synthetic 2025 exercises acquisition, immutable receipt recovery, successor registration, expected-old activation and monthly reuse. It makes no claim about live availability.

The [Mac-local acceptance record](local_acs5_succession.md#mac-local-offline-acceptance-passed) separately confirms real-data compatibility with the 2011–2024 predecessor. All 22 analytical and two reporting artifacts matched L-P1 exactly, including 13,504 regime assignments.

### Governed refresh sequence

| Stage | Scope and decision boundary |
| --- | --- |
| R0 | Preserve [August R3 data](audit/august_2026_production_refresh_closeout.md), [Macro release](audit/august_2026_macro_production_closeout.md), Local L-P1, accepted mappings, configuration and v0.2 evidence. |
| R1A | [Historical ACS monthly handoff](runbooks/recurring_acs_readiness.md). Prove current-state reuse, independent reconstruction, annual succession boundaries and recovery offline. |
| R1B | In parallel with integration engineering, separately authorize read-only provider release and geography discovery. Review vintage eligibility, delays, revisions, mappings and intervening coverage before choosing a reporting month. |
| R2 | Review serving provenance and cycle binding before preparation. Verify Local predecessor packages, annual eligibility, runtime parity and recovery. Initial publication, registration, activation and hosted execution remain independently gated. |
| R3 | Separately approve acquisition and candidate writes before enabling an eligible catalyst. Verify twelve physical results, ten logical/direct entries, historical continuity and immutable receipts. Review and authorize canonical and serving preparation and promotion separately. |
| R4 | Separately authorize unchanged Macro and Local execution. Verify both runs, coverage, cutoff, restatements, provenance and frozen-input integrity before refreshed analytical artifact acceptance. |
| R5 | Separately authorize output publication and operational closeout. Require immutable readback, deployment verification where applicable and recovery evidence. Shared workspace hosting remains deferred. |

L-P4 operational integrity requirements apply at each relevant boundary. C.4 and full L-P3D resume after R4 acceptance. Remaining product acceptance and shared hosting are deferred, with all obligations retained. Preserve the approved design, Deanwood and relevant ZIP use cases, and separate Macro and Local policies. Full historical point-in-time reconstruction remains a subsequent prerequisite for historical backtesting and recalibration. Preserve observation, publication and availability evidence for this refresh and keep as-published, restated and reconstructed histories distinct.

### L-P3 shared visualization and acceptance

L-P3A architecture discovery and L-P3B product design are closed. The [shared visualization contract](contracts/shared_visualization.md) records approved decisions. The refresh sequence above governs timing.

1. **L-P3C.1 Shared visualization foundation** accepted offline. See [Mac-local acceptance](contracts/shared_visualization.md#l-p3c1-implementation-acceptance).
2. **L-P3C.2 Core market briefing** accepted offline in [PR #336](https://github.com/chineduezebuiroh/realestate-intel/pull/336). [Final Mac gate passed](contracts/shared_visualization.md#l-p3c2-final-acceptance) with 76 regression tests, both smokes, exact numerical parity, approved real-data visuals and a verified merge tree.
3. **L-P3C.3 Navigation and discovery** accepted offline as v0.2. See the [final Mac gate and founder approval](contracts/shared_visualization.md#v02-workspace-review).
4. **L-P3C.4 Evidence and supplementary views**. Investigate hierarchical signed axis → dimension → metric → feature contributions. Default expandable metric-level feature drilldowns to collapsed. Separate scores, configured weights, effective weights and weighted contributions by level. Keep numerical audit tables secondary. Use persisted lineage where available without independent scoring.
5. **L-P3D Visualization acceptance**
6. **L-P4 End-to-end acceptance**

**Deferred to engine validation and source coverage.** The frozen August 2026 audit found driver gaps in 27 of 64 CBSAs and 1 of 163 counties. All 227 markets were classified and reconciled. In those future workstreams, investigate the causes of the concentrated CBSA gaps and their analytical implications for interpretation and stability. No cause or policy change is established by this finding.

Historical integrity, engine validation, calibration and forecasting commitments above remain in force. Future forecasting visualization should show 12 months of projected coordinates alongside the recent plane and historical trajectory, visibly distinct from observed history. See [deferred requirements](contracts/shared_visualization.md#deferred-product-requirements).

L-P2A through L-P2C are accepted implementation gates. Local analytical policy remains frozen.

Operational gates remain open for initial hosted publication and registration, production pointer activation, live vintage acquisition after provider, geography, variable and mapping review, successor publication and registration, and explicit expected-old activation. Integrated monthly refresh and hosted Local execution require separate review and authorization. Hosted Local execution remains disabled by default.

A shared Macro and Local calibration-objective investigation remains explicitly deferred. Revisit the existing Macro evidence and assess dynamic range and attenuation, feature and dimension cancellation, cyclical signal versus short-term noise, responsiveness versus stability, normalization and weighting, historical transition effectiveness, and eventual out-of-sample forecasting usefulness. Greater range utilization alone is not an optimization objective. This investigation remains deferred and does not reorder the critical path.

The following work is deferred and does not interrupt or reorder active implementation gates. The refresh sequence governs operational gates. Shared historical integrity and engine validation remain prerequisites for subsequent research. Current production policies stay frozen.

The intended architecture has three complementary layers at both Macro and Local scales, using shared infrastructure and geography-appropriate inputs:

1. **Cyclical Regime Engine:** Macro and Local regime models, classifications, trajectories, and turning-point intelligence.
2. **Structural Market Profile:** independently accessible demographic, economic, purchasing-power, and long-term market fundamentals.
3. **Cross-Market Opportunity Intelligence:** comparative screening, structural–cyclical divergence detection, and eventual capital-flow and opportunity forecasting.

These layers are future direction, not a claim that all capabilities are implemented. Geographic relationships must not automatically inherit numeric values from a parent geography.

### Product milestones and refresh dependencies

Product versions describe user capabilities. Engineering phases and their acceptance gates still govern delivery.

| Version | Capability | Evidence and status |
| --- | --- | --- |
| v0.1 | Individual market briefing | L-P3C.2 accepted offline |
| v0.2 | Integrated Macro/Local workspace | L-P3C.3 accepted offline on `9e38864` |
| v0.3 | Analytical evolution and structural–cyclical opportunity intelligence | Research proposal only |
| v0.4 | Forecasts and projected opportunity transitions | Proposal contingent on historical validation |

**Before refresh.** Preserve the accepted frozen v0.2 implementation and its evidence. Apply the founder-approved sequencing above and retain every deferred acceptance obligation. Confirm the applicable source, vintage, mapping, configuration, artifact and operational approvals before any live action. Preserve the August baseline and run the next authorized refresh with unchanged methodology. Record run, data and configuration identities for the refreshed research control.

**After refresh.** Compare the refreshed control with frozen August before testing alternatives. Broader historical reconstruction, engine validation, calibration, CBSA coverage investigation and the studies below can follow the unchanged run. Preserve point-in-time input checks for the run itself. Resolve historical integrity and validation prerequisites before drawing research conclusions. Publication, registration, activation and hosted execution retain their own gates and receive no approval here.

#### Point-in-time historical integrity

The founder requires durable, immutable, versioned historical scores and coordinates for both the structural and cyclical engines across Macro and Local markets. Preserve three distinct histories for each market and evaluation date.

| History | Evidence and use |
| --- | --- |
| As-published | Preserve the exact outputs released at the time, their release timestamp and original run identity. |
| Point-in-time reconstructed | Reproduce what could have been computed at the historical cutoff using only information available then. Record the reconstruction date and evidence separately from actual publications. |
| Restated | Identify later revisions, corrected mappings or revised methodology and the vintage used. Keep these series separate from contemporaneous evaluations. |

Bind each series to its methodology and configuration versions, source vintages and availability timestamps, mapping versions, normalization window and input and output identities. Historical evaluations must exclude future observations, subsequent revisions, distributions fitted with later data, mappings unavailable at the cutoff and any other information unavailable then. Record gaps where the required vintage cannot be verified. Every methodology change creates a separately identified series, including any backcasts. Never overwrite accepted history or pass a later backcast off as an original release. These are roadmap requirements only.

#### v0.3 research hypotheses

- **Simpler cyclical evidence.** Test removing Affordability and Permit Intensity separately and together from cyclical scoring while retaining both as contextual evidence. Compare interpretability, structural separation, stability, coverage and transition performance with unchanged v0.2 on matched vintages and markets. Report deterioration as well as gains by market and period. Leave replacement weights open.
- **Permits and inventory.** Keep the existing property types and permit series. Compare permits at month t with active inventory at t + k for every integer k from −24 through +24. Positive k means permits lead, negative means inventory leads and zero is contemporaneous. Control for seasonality, trends and serial dependence. Report paired sample sizes by lag, uncertainty accounting for multiple lag tests, market heterogeneity and stability over historical windows. Select candidates on training data and validate on held-out periods. Prefer a common lag only if supported. Assess redundancy and double counting. Consider contemporaneous or lagged scoring, or forward-looking context alone. Admit inconclusive findings and infer no causality.
- **Structural Market Profile.** Test an independent engine using population, household income and GDP. Compare level and change definitions, within-market historical normalization, metric scores and governed aggregation to a candidate [−1, +1] scale. Evaluate normalization stability, reporting frequency, revisions, freshness and geographic availability. Leave missing evidence unavailable. Never substitute zero or parent values.
- **Position matrix.** Evaluate C = (Demand + Supply) / 2. With equally scaled axes, signed perpendicular distance from the 135°/315° boundary along 45°/225° is (Demand + Supply) / √2. Dividing by √2 normalizes the extremes of the [−1, +1]² domain at (±1, ±1). Verify axis orientation, economic meaning, normalization and information lost when different regimes project to the same position. Preserve the full classification and coordinates. The founder prioritizes one position-based 2×2 discovery matrix for v0.3. Pair the independently calculated structural score with the candidate projected cyclical score. Show direction through historical trajectories and derived change attributes on that matrix. Validate and accept each score independently before adoption. No opportunity flags or investment recommendations are authorized.

#### v0.4 forecasting proposal

Add forecast trajectories to the same position matrix, clearly distinguished from observed history. Cap initial forecasts at 12 months, with 12 monthly, four quarterly or one annual period. Compare current and projected structural–cyclical profiles. Test observed permits as an inventory predictor only with evidence available at forecast origin. Reconstruct point-in-time vintages, releases and revisions and require rolling historical holdouts against simple baselines before use. Evaluate meaningful boundary crossings, transition magnitude, persistence and uncertainty, including false crossings and interval coverage.

## Regime Intelligence

- Implement the Macro Regime confidence framework.
- Complete historical backtesting.
- Develop forecast score, coordinate, regime, and transition generation.
- Continue evidence-driven refinement of regime scoring methodology.

## Geographic Expansion

- Extend macro intelligence to additional geographic resolutions where appropriate.
- Develop deterministic, governed approaches for geographic aggregation and relationships; do not automatically inherit numeric values from parent geographies.

## Market Intelligence

- Expand capital-market integration and develop capital-flow analytics as part of the cross-market layer. Eventual capital-flow and opportunity forecasting should be coordinated with Regime Intelligence forecasting, not built as a duplicate workstream.
- Develop independently accessible Structural Market Profiles and advanced market-profile intelligence for Macro and Local geographies. Review existing Market Context metrics and their analytical visibility; evaluate cadence-aware structural feature definitions and normalization, including real versus nominal income comparisons. Research additional indicators only through governed metric eligibility review.
- Develop and validate separate definitions of structural strength (level) and structural improvement or deterioration (direction). Coordinate comparative market screening and divergence research with the opportunity framework below.
- Benchmark existing market intelligence platforms for visualization and information architecture. Evaluate geographic explorers, interactive opportunity matrices, market profiles, and historical trajectories.
- Investigate historical predictive effectiveness before using the framework for opportunity rankings or capital allocation.

### Structural–Cyclical Opportunity Matrix

Retain the earlier framework relating **cyclical direction** to **structural direction** as a research concept. It requires no separate dashboard and carries no scoring or investment recommendation authority. Research must distinguish structural strength from structural improvement, and cyclical regime position from cyclical direction; neither axis substitutes for its corresponding level or position.

| Cyclical conditions | Structurally strengthening | Structurally weakening |
| --- | --- | --- |
| Strengthening | Broad-based growth | Potential temporary rebound |
| Weakening | Potential countercyclical opportunity | Compounding downside risk |

Develop and validate the framework before any operational use. The Local ACS5 investigation provides an illustrative motivation: in ZCTA 20019, median household income rose from $39,874 in the 2020 ACS5 vintage to $58,296 in the 2024 vintage, while population fell from 65,769 to 63,380 and the experimental L-B0 price-based Demand proxy deteriorated over the latest twelve-month review period. These observations motivate investigation of divergence; they do not establish gentrification, causation, or investment attractiveness. The ACS5 estimation periods overlap, the income comparison is nominal, geographic comparability must be assessed, and estimates carry sampling uncertainty.

- Expand automated diagnostics and regime-health monitoring.
- Develop metric, dimension, axis, transition, and assignment trace tools.
- Formalize artifact lifecycle and retention contracts.
- Enforce downstream row-order invariance.
- Continue consolidating shared diagnostic and comparison infrastructure.
- Maintain architecture documentation and ADR coverage.

---

# Section 7 - Major Milestones

Significant milestones in the evolution of the Regime Engine include:

- Established the foundational indicator taxonomy.
- Built the deterministic feature engineering framework.
- Introduced immutable artifact-driven production workflows.
- Implemented selector-based feature identity.
- Standardized engineering contracts across production runs.
- Completed deterministic as-of alignment.
- Established dimension-based regime scoring.
- Introduced smoothing experimentation infrastructure.
- Implemented linked price-family recalculation.
- Completed demand contribution diagnostics.
- Began dimension-specific empirical investigations.
- Transitioned the project from infrastructure development to analytical refinement.
- Promoted shared production-safe linked Price/Affordability implementation.
- Integrated linked MA12 Price/Affordability behavior into a production candidate.
- Implemented generalized persisted-run production comparison.
- Persisted detailed axis-contribution and cancellation comparison records.
- Built aggregate and geography-specific production-review visual diagnostics.
- Verified exact Supply-axis isolation during the linked Price integration.
- Established county-level production calibration as the current engineering phase.
- Formalized Regime Engine architecture and ADR documentation.
- Promoted the closed Price calibration decision: MA12 with P6 (35/20/45) for
  both direct Price metrics; historical diagnostic policies are superseded.

---

# Section 8 - Lessons Learned

Several engineering principles have consistently emerged throughout development.

- Deterministic systems are easier to validate, maintain, and extend.
- Stable engineering contracts reduce downstream complexity.
- Explicit artifacts outperform implicit application state.
- Diagnostic tooling frequently reveals incorrect assumptions before production deployment.
- Infrastructure maturity enables faster analytical iteration.
- Documentation significantly improves long-term maintainability and continuity across development sessions.

---

# Section 9 - Document Maintenance

This roadmap is intended to provide a high-level historical record of the Regime Engine's evolution.

It should be updated whenever:

- a major implementation phase is completed;
- long-term development priorities change;
- significant architectural milestones are reached; or
- the project's strategic direction materially evolves.

Detailed implementation decisions should be documented within the corresponding phase decision documents rather than duplicated here.
> **Phase 8c geography identity:** `config/geo_manifest.generated.csv` is the
> authoritative registry. Governed migration resolves older persisted IDs;
> `config/geo_manifest.csv` is evidence only. Macro v1 admits counties only,
> with CBSA metro deferred as a future macro extension. ZIP is reserved for a
> future local regime; city has no current macro or local-regime role. All
> non-county levels are removed before challenger materialization.

## Deferred calibration roadmap

Capital Markets production calibration is closed with the promoted
MW-TEMPERED-C policy. Next is Affordability feature decisions and derivation-order
confirmation; no Affordability decision is made by the Capital Markets pass.

A later BPS visual review remains deferred for DC, Essex, Montgomery, Prince
George's, Fairfax, San Francisco, and Los Angeles. Its future plots are raw
monthly permit units, the incumbent transform, MA12 structural level, and the
normalized permit-activity score. No BPS implementation is part of this pass.

## Capital Markets native feature closure (2026-08-18)

Capital Markets feature calibration is closed and its metric-specific production feature policies are frozen pending material evidence. The next Capital Markets workstream is separate family metric-weight calibration. The existing long-term-rates/Fed-Funds/spreads allocation remains 45/10/45; no family-weight candidate grid has been promoted. Until that work closes, Capital Markets is not fully frozen.

## Capital Markets spread-polarity repair (2026-08-18)

The canonical `spread_10y_2y` source boundary is being repaired after exact
evidence showed that physical `fred_spread_2y_10y` (`2Y - 10Y`) was mapped
without inversion. P7 is retained only as a revalidation baseline; P4, P2, P1,
P5, and P9 remain provisionally valid. Existing F0-F9 evidence is preserved but
invalidated pending corrected spread-only feature calibration and a later local
family-weight rerun. No family-weight production policy has been selected.

## Corrected 10Y-2Y feature-policy closure (2026-08-18)

Corrected `spread_10y_2y` feature revalidation is closed at P6 (60/5/35), with the source-polarity repair validated and original P7 retained as historical defect-era evidence. Next, materialize the fresh immutable corrected Capital Markets feature-policy production baseline. The next analytical step is then a local F0-F9 family-weight calibration rerun against that baseline; family calibration is not complete and no family-weight production policy has been selected.

## Capital Markets final closure (2026-08-18)

Capital Markets is complete under ADR-014 and the F4 freeze contract:

- native feature calibration = `closed`;
- polarity repair = `closed`;
- corrected spread feature revalidation = `closed`;
- family metric-weight calibration = `closed`;
- intra-family calibration = `not_required`;
- Capital Markets = **fully frozen**.

Human-approved F4 assigns 35% to Long-Term Rates, 10% to Fed Funds, and 55% to Spreads, with equal within-family metric weighting and no automated winner. The corrected F0-F9 rerun—not invalid defect-era evidence—is the decision basis. Preference-driven retuning cannot reopen the freeze.

The sequence at that stage was:

1. Macro Regime Visualization MVP;
2. CBSA/metro expansion;
3. local-regime layer;
4. regime-informed forecasting integration;

subject to existing roadmap governance. No additional Capital Markets calibration campaign is planned.
