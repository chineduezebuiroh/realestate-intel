# August 2026 Macro Regime production closeout

**Disposition:** Operationally complete; close the workstream upon acceptance of this documentation PR. This record closes Macro execution and publication, separately from the [August ACS data and serving refresh](august_2026_production_refresh_closeout.md). It records the supplied independent acceptance evidence; this documentation change did not repeat the production run, byte reconciliation, or live verification. The release and workflow metadata were also checked against GitHub for this closeout.

## Production identity

| Item | Identity |
| --- | --- |
| Reporting month | `2026-08` |
| Production run | `macro_regime_production_202608_corrected_ec64d03c751e1117` |
| Scoring execution commit | `e9f5726a183af8dcbaee45643d337ad4962fa000` |
| Deployment commit | `b887e0bccce8397b524ba8b7634d851c83395995` |
| Source Set | `source_set__2026-08__v2__a88bd59a72d95e13` |
| Canonical market artifact | `market__2026-08__r3__ad3ee357861fa93e` |
| Serving artifact | `serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117` |
| Serving database SHA-256 | `2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c` |
| [Release tag](https://github.com/chineduezebuiroh/realestate-intel/releases/tag/macro-regime-2026-08-corrected-ec64d03c751e1117-v1) | `macro-regime-2026-08-corrected-ec64d03c751e1117-v1` |
| Release ID / asset ID | `479548638` / `870466954` |
| Asset | `macro_regime_production_202608_corrected_ec64d03c751e1117.tar.gz` |
| Package SHA-256 | `af425638c3d182a52e42bdc4764383ecb9f5d37c39c620542303b8d76491f2aa` |
| Package size / published | 85,622,039 bytes / `2026-12-12T14:41:08Z` |
| Release immutability | independently verified `true` |
| [Deployment workflow run](https://github.com/chineduezebuiroh/realestate-intel/actions/runs/48986952354) | `48986952354` |
| Build / deployment jobs | `150672517587` / `150672888441` |
| Production URL | https://chineduezebuiroh.github.io/realestate-intel/ |

The engine evaluated coverage through September; publication explicitly selected August and cut the displayed snapshot and trajectory at August month-end. September evaluation coverage is not the publication month. The earlier `capital_markets_f4_production_20260818` production run and its [release](https://github.com/chineduezebuiroh/realestate-intel/releases/tag/macro-regime-f4-production-20260818) remain historical artifacts; this closeout does not replace or alter them.

## Acceptance evidence

The recorded acceptance gates passed:

- Governed serving input materialization and preflight; frozen Macro Regime execution; persisted artifact integrity **29/29**.
- Analytical acceptance with the limitations below; reporting-month integration and regression testing; deployment workflow implementation and integration.
- Local archive validation and extracted artifact reconciliation; independent byte reconciliation of both draft and published release; successful GitHub Pages deployment.
- Independent live verification of **3/3** output hashes, run identity, reporting cutoff, trajectory cutoff, classification and coordinates.

The independently verified Washington, DC snapshot as of **2026-08-31** is major regime `recovery`, minor regime `early_recovery`, Demand `-0.14428274526538307`, and Supply `-0.25562828456474124`. GitHub reports successful build and deployment jobs at the deployment commit above. These acceptance results do not remove the limitations below.

The [serving input contract](../contracts/macro_serving_input_v1.md), [reporting-month contract](../contracts/macro_regime_reporting_month.md), and [static deployment contract](../contracts/macro_regime_static_deployment.md) govern their respective boundaries. [PR #280](https://github.com/chineduezebuiroh/realestate-intel/pull/280) repaired governed serving ingestion; [PR #299](https://github.com/chineduezebuiroh/realestate-intel/pull/299) implemented explicit reporting-month selection; [PR #320](https://github.com/chineduezebuiroh/realestate-intel/pull/320) closed the data refresh; and [PR #321](https://github.com/chineduezebuiroh/realestate-intel/pull/321) implemented the five-input deployment contract. Their earlier point-in-time evidence limitations are not retroactively rewritten. Frozen scoring decisions, including [ADR-009](../adr/ADR-009-adopt-affordability-ma12-p4.md), [ADR-011](../adr/ADR-011-adopt-supply-s8-metric-weights.md), and [ADR-014](../adr/ADR-014-adopt-f4-capital-markets-family-weights-and-freeze-capital-markets.md), remain in force with their existing governance.

## Accepted analytical and evidence limitations

- **Verified finding:** history was restated between F4 and corrected August production. For July common geographies, major classifications changed in 75/227 (33.0%) and minor classifications in 131/227 (57.7%). F4 versus corrected production is not a controlled ACS causal attribution experiment. A historical coverage boundary shift and initialization sensitivity require future investigation; neither is established here as the cause of the changes.
- **Accepted limitation:** annual structural inputs have a different freshness cadence from monthly inputs. Their age affects confidence in interpretation; it is not evidence of a scoring failure.
- **Accepted test exception:** the reporting-month integration full suite had 153 unsuccessful ACS test identities and outcome categories independently reproduced on the pre-integration baseline. Exception signatures were not exhaustively compared, so this does not prove every failure had the same cause.
- **Runtime provenance limitation:** production scoring used Pandas 2.1.4 rather than the pinned 2.2.2. Semantic equivalence was not independently established. The historical F4 execution and exact input provenance also have limitations; do not claim exact historical reproducibility.

## Deferred technical debt

This register consolidates closeout follow-up; it does not authorize a new run or reopen the accepted investigation. The [canonical roadmap](../regime_engine_roadmap.md#current-development-sequence-december-2026) provides sequencing.

| Debt / open question | Future work |
| --- | --- |
| Historical restatement, coverage boundary and initialization sensitivity | Investigate attribution, window and initialization stability; preserve as-published and restated trajectories and reconstruct point in time only where vintages permit. A causal explanation remains a hypothesis until tested. |
| Annual structural freshness and confidence | Develop cadence-aware confidence and coverage policies and make their implications interpretable. |
| Runtime reproducibility | Resolve the Pandas version divergence and assess semantic equivalence; preserve runtime and input provenance. |
| Legacy monthly refresh orchestration | Integrate with the governed five-input deployment contract before reuse; its old four-input dispatch is incompatible. |
| Immutable releases | Repository-wide immutable releases are enabled; review existing automated publishers for compatibility. |
| Actions runtime | Address the GitHub Actions Node.js 20 deprecation warning. |
| Serving provenance and promotion | Reconcile builder-reported Git SHA with workflow checkout pin and review pointer advancement before final remote validation, as recorded in the [data refresh closeout](august_2026_production_refresh_closeout.md#superseded-state-and-follow-up) and [ADR-003](../adr/ADR-003-artifact-first-deterministic-pipeline.md). |
| Historical F4 provenance | Preserve the run and release and document execution and exact-input gaps; do not infer missing provenance. |
| Reporting-month automation | Decide how a verified run binds to its Source Set and cycle before automatic resolution, as described in the reporting-month contract. |
