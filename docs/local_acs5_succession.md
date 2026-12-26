# L-P2C annual Local ACS5 succession

## Mac-local offline acceptance passed

The Mac-local run tested commit `f0e919b04e88f9fb45259b820549a7a57d51ec51`, tree `7ba4ab82f9473c29b6f44bd6eb555da658a072b0`. All 60 regression tests, smokes 202 and 207, and Git diff integrity checks passed.

**Synthetic successor validation.** The 2025 fixture exercised authorized acquisition, receipt recovery, preservation of historical identities, registration, expected-old activation in a disposable catalog and monthly resolution. Live 2025 availability and geography compatibility remain unverified.

**Real-data predecessor compatibility.** The frozen August R3 run used the accepted 2011–2024 inventory. It retained 14 source artifacts, 23 acquisition receipts, 2,897 physical observations, 55 governed omissions and 139 eligible ZIP geographies. All 22 analytical and two reporting artifacts reconciled exactly to L-P1, including 13,504 regime assignments. The accepted aggregate, package, binding and resolution identities matched exactly.

The receipt recorded no network use, remote publication or production activation. Frozen inputs remained unchanged.

| Mac-local evidence | Value |
| --- | --- |
| Candidate run manifest SHA-256 | `fd28671f69370103684d3960ed586e256c2d28e82aafa533d2699e570103817e` |
| Receipt path | `artifacts/local_acs5_governed/lp2c_august_r3_offline/receipt.json` |

## Offline acceptance procedure

From a clean checkout with Python 3.11, requirements.txt and pytest installed, run

```sh
./scripts/accept_local_acs5_successor_offline.sh
```

Require exit zero for pytest and both offline smokes. This is a fixed test list with temporary storage, fixture HTTP clients and disposable catalogs. The succession test uses one mapped ZIP across 14 historical vintages, one synthetic 2025 request and a small DuckDB serving fixture. It substitutes the synthetic root ID and package digest only in the test. It exercises the actual 139-ZIP eligibility filter, inventory verification, composition, monthly binding and scoring. The separate transport fixture exercises two months without acquisition. The Macro checks cover the accepted ACS family, ten-member promotion, recovery and the eight-stage reference output.

The synthetic counts are intentionally small. For historical compatibility on the Mac, rerun the [August R3 acceptance procedure](local_monthly_acceptance.md#august-r3-real-data-acceptance) in fresh output. Require the original annual ID and package digest in the [roadmap](regime_engine_roadmap.md), inventory `aeb38a36e23e7d2f28ff873810bf659f0a86b02475024875025384521bed68fc`, 23 receipts, 2,897 facts and 55 omissions. Require equality across 22 analytical and two reporting artifacts including 13,504 assignments. Those counts apply to the predecessor only.

## Later operator review

These steps describe separate authorization decisions. No live readiness or execution approval is implied. Use the functions in `regime.local_acs5_successor`. The complete offline example is in `tests/test_local_acs5_successor.py`.

1. First complete the separately reviewed initial publication, registration and activation. Read the accepted Local record and resolve its exact package. Materialize the verified annual inventory. With no vintage change, use the existing monthly path directly. It needs neither provider evidence nor Census credentials.
2. For the immediately following vintage, retain the official discovery, geography and variable captures. Have a reviewer confirm dataset availability, whole ZCTA summary level 860, the 2020 geography basis, variable definitions and the exact covered ZCTA list. Prepare provider JSON containing `dataset` (one exact Census discovery entry), `available` (true), `summary_level` ("860"), `geography_vintage` (2020), `variables` (metadata keyed by B01003_001E and B19013_001E) and `zctas` (sorted five-digit strings). The annual code validates the selected metadata offline. Human review establishes the authenticity of captures.
3. Supply a new signed-off mapping list for the previous vintage's mapped ZIP scope. Review each ZIP and native ID individually, even when codes match. Explicitly record `reviewed_same_2020_basis` for continuity and `not_established` for boundary equivalence. Use the historical acceptance identity and the provider JSON digest as each row's evidence hash. A changed basis, crosswalk, expanded or contracted scope, or uncertain continuity blocks succession pending separate policy review. Missing provider cells follow existing omission rules. Keep the original acceptance, mapping and evidence ZIP intact.
4. Use the existing approval structure with vintage, named reviewer, approved disposition, acceptance identity, mappings and `provider_geography_evidence_sha256`. Compute `approval_id` with the repository's `sha256_json` over all other fields. Inspect the preflight with `python -m scripts.plan_governed_local_acs5_cycle --binding BINDING --target-month YYYY-MM --proposed-vintage YEAR --approval APPROVAL --provider PROVIDER --output NEW_FILE`. Call `authorize` with the verified predecessor manifest, same month, approval, provider and historical mappings plus `additions(inventory)`. Have an independent operator review and pin the returned authorization ID, batch parameters, predecessor and evidence before any request. A content hash alone does not grant permission.
5. Only after explicit acquisition approval, inject the HTTP session and secret into `acquire` with the separately pinned `expected_authorization_id`, current catalog, resolver and a dedicated local workspace. Never put a key in evidence or logs. Retain the returned candidate and the authorization directory. Reuse that directory after interruption to replay completed receipts and rebuild missing packages. Stop on conflicting or corrupt evidence, preserve it for review and recover exact bytes from trusted storage. Never overwrite a completed receipt or silently refresh history.
6. Review the new source and aggregate digests and the full predecessor prefix. Under separate publication approval, call `publish_candidate` with the approved package SHA-256, candidate directory, repository, commit, time and governed publisher. The GitHub publisher supplies actual release and asset IDs in verified receipts. The fixture uses explicit asset IDs. Retain both record/receipt pairs. Publication does not persist the catalog.
7. Under separate registration approval, call `register_candidate` against a fresh catalog. Persist the validated pairs in source then aggregate order with `GitHubCatalogCAS.add`. Re-read and verify both identities and all unchanged pointers. Resume a partial registration with identical evidence. Stop on any conflict.
8. After independent readback and activation approval, call `GitHubCatalogCAS.activate_local_acs5` with the exact reviewed aggregate, an empty verification workspace and explicit `expected_old` equal to its accepted predecessor ID. This verifies every source and receipt and writes using the catalog blob precondition. After an uncertain write, read back before retrying. A stale predecessor requires a fresh review. Verify that only the Local pointer moved.

The v2 inventory embeds the authorization chain. Each source retains its own mapping and evidence digests. Monthly resolution checks the registered aggregate chain through the pinned initial package, with no provider discovery. Hosted Local execution stays disabled by default and requires separate authorization for the exact cycle, serving ID and current annual ID.
