# L-P2B review and acceptance

The release, activation and scoring gates are independent. The default monthly workflow has no Local step. A matching authorization string records explicit operator intent. Repository permissions and separate human approval remain necessary. Never put a credential in the authorization string.

## Offline review only

Use a clean checkout of the draft head with Python 3.11, requirements.txt and pytest. Leave GITHUB_TOKEN and Census credentials unset. Use synthetic fixtures only.

```sh
python -m pytest -q tests/test_local_monthly_offline.py tests/test_local_acs5_transport.py tests/test_governed_local_acs5.py tests/test_local_production.py tests/test_local_lb1.py::test_macro_eight_stage_equivalence_fixture
python -m scripts.smoke_tests.202_cohort_promotion
python -m scripts.smoke_tests.207_phase3_hosted_handoff_and_serving
```

Require two completed fixture runs with different serving IDs and independently verified bindings, identical annual identity, and no provider access. The fixture substitutes synthetic geography and serving data at the composition boundary. It exercises actual package publication through an in-memory GitHub API, catalog CAS, readback, annual materialization, binding verification and scoring. Check rejection of wrong cycle/month/serving ID, absent pointers, corrupted downloads, stale expectations and altered bindings. Smoke 202 must preserve Local through Macro recovery. Check L-P1 reconciliation and all eight Macro stages. Stop on any difference.

## August R3 real-data acceptance

Mac-local offline acceptance passed at commit `1e4b3e86e0e8e32067d263569b49b1d067671baa`, tree `671065367a92fa5e1a485302410a9cc5892a7bdc`. All 27 regression tests passed.

The monthly run reconciled exactly to L-P1 across 22 analytical and two reporting artifacts, including 13,504 regime assignments. It covered 139 eligible geographies, 2,897 ACS5 observations and 55 governed omissions. The accepted annual aggregate and binding identities matched exactly. Frozen inputs remained unchanged.

Candidate run manifest SHA-256 was `1396c684b615eb487cda3aa9e279a8688afc0335197d071975d381375feac374`. The run used an in-memory fixture catalog with no network access, remote publication or production activation.

## Offline reproduction procedure

Use the reviewed PR head in the Mac repository with the accepted files and the same Python environment as L-P2A. Verify the printed commit against the review. Leave the frozen inputs in place. Allow room for a tar package and an extracted copy of the database, the annual materializations and one scored run. The output directory must be new. A failure may leave partial diagnostics. Preserve them and choose a fresh output for any reviewed retry.

```sh
git rev-parse HEAD
env -u GITHUB_TOKEN -u GH_TOKEN -u CENSUS_API_KEY PYTHONPATH=. \
  python -m scripts.accept_local_monthly_offline \
  --stage-dir artifacts/local_acs5_governed/lp2_source_staging \
  --db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --production artifacts/local_regime_production/runs/local_production_august_2026_r3_v1 \
  --output artifacts/local_acs5_governed/lp2b_august_r3_offline
```

Require a zero exit and the **top-level** `artifacts/local_acs5_governed/lp2b_august_r3_offline/receipt.json`. The intermediate annual receipt alone is insufficient. Verify the following before accepting the run.

- `status=passed`, `catalog=in_memory_fixture_only`, `production_activation=false`, `remote_publication=false`, `network_used=false` and `frozen_inputs_unchanged=true`.
- The [accepted annual identity and package SHA-256](regime_engine_roadmap.md) match. Expect 14 source artifacts, 23 acquisition receipts, 2,897 physical observations, 55 omissions and 139 eligible geographies.
- Cycle `monthly_cycle__2026-08__a9e022a980d29cd7`, month `2026-08`, serving DB SHA-256 `2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c`. The binding ID must equal the accepted stage binding. The new fixture serving ID must differ from the legacy serving ID.
- The run manifest records catalog input mode, the reviewed git SHA, the approved configuration and the exact cycle resolution. Review any dirty-worktree flag before relying on the receipt. The generated run lives under the output's `runs/` and has no production standing.
- Exact keyed reconciliation to the pinned L-P1 manifest across 22 full-history analytical tables, 13,504 assignments and both reporting tables. The existing Parquet vintage-list normalization applies. No numerical tolerance is allowed.

The utility reads the tracked R3 lineage, copies only the historical canonical and Source Set records into the fixture, and wraps the unchanged database with an offline-only validation block. It leaves the legacy manifest and all durable pointers untouched. The actual monthly stage performs geography validation, serving composition, binding verification and scoring. Stop after receipt review. This gate grants no production permissions.

The separate raw-path L-P1 reproduction command requires `--offline`.

## Later operator gates, outside this acceptance

Use a fresh workspace per invocation. Read the catalog at config/artifact_catalog.json on the reviewed repository and branch. Record its blob SHA and all accepted pointers before and after each operation. Stop on drift, partial publication, failed verification or CAS conflict. Inspect any inactive objects and repeat only after review. Never move a pointer to recover a partial upload.

1. After publication approval only, the entry point is `python -m scripts.local_acs5_initial publish` with `--repository --branch --stage --stage-id --workspace --authorization`. The exact confirmation is `PUBLISH/<owner/repo>/<branch>/<aggregate-id>/<package-sha256>/<stage-id>`. The pinned offline rebuild precedes writes. Review all physical source records and the aggregate after remote readback. Every accepted pointer must remain unchanged.
2. After independent activation review, the same module accepts `activate` with `--repository --branch --workspace --expected-old absent --authorization`. Confirmation is `ACTIVATE/<owner/repo>/<branch>/<aggregate-id>/<package-sha256>/absent`. Require the Local pointer alone to change. There is no succession mode.
3. During a separately approved future serving preparation, supply `--local-cycle` to the existing `jobs.monthly_refresh.serving_hosted` entry point before the serving plan is frozen. The accepted canonical record must reference the accepted Source Set for that cycle. The serving identity covers validation.cycle_id and validation.reporting_month. Existing snapshots lacking either field are ineligible. Do not replace an existing frozen plan. Serving promotion keeps its existing authorization.
4. After execution approval only, the same serving entry point accepts `--execute-local-for <accepted-serving-id> --local-cycle <cycle-id>` with `--repository --branch --workspace --git-sha --output --authorization-token`. Confirmation is `EXECUTE_LOCAL/<owner/repo>/<branch>/<cycle-id>/<serving-id>/<aggregate-id>`. Use read-only credentials and a separate report path. This mode excludes `--live`. Check inputs/resolution.json against the run manifest and inputs/binding.json. Archive the reviewed run separately. No catalog change or Census acquisition belongs here.

L-P2B offline acceptance is complete. Hosted publication, activation and execution each remain subject to separate approval. L-P2C is the next active implementation gate.
