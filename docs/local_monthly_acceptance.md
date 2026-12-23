# L-P2B review and acceptance

The release, activation and scoring gates are independent. The default monthly workflow has no Local step. A matching authorization string records explicit operator intent. Repository permissions and separate human approval remain necessary. Never put a credential in the authorization string.

## Offline review only

Use a clean checkout of the draft head with Python 3.11, requirements.txt and pytest. Leave GITHUB_TOKEN and Census credentials unset. Use synthetic fixtures only.

```sh
python -m pytest -q tests/test_local_acs5_transport.py tests/test_governed_local_acs5.py tests/test_local_production.py tests/test_local_lb1.py::test_macro_eight_stage_equivalence_fixture
python -m scripts.smoke_tests.202_cohort_promotion
python -m scripts.smoke_tests.207_phase3_hosted_handoff_and_serving
```

Require two completed fixture runs with different serving IDs and independently verified bindings, identical annual identity, and no provider access. The fixture substitutes synthetic geography and serving data at the composition boundary. It exercises actual package publication through an in-memory GitHub API, catalog CAS, readback, annual materialization, binding verification and scoring. Check rejection of wrong cycle/month/serving ID, absent pointers, corrupted downloads, stale expectations and altered bindings. Smoke 202 must preserve Local through Macro recovery. Check L-P1 reconciliation and all eight Macro stages. Stop on any difference.

For an optional Mac-only readback use the frozen accepted stage and its reviewed stage ID with `python -m scripts.accept_local_acs5_aggregate_offline --stage-dir <frozen-stage> --expected-stage-id <reviewed-id> --output <new-directory>` and the L-P2A offline procedure in a fresh directory. Require the exact aggregate and package digest in the [roadmap](regime_engine_roadmap.md). No production action is part of this review. The raw-path runner now requires `--offline` for L-P1 reproduction.

## Later operator gates, outside this acceptance

Use a fresh workspace per invocation. Read the catalog at config/artifact_catalog.json on the reviewed repository and branch. Record its blob SHA and all accepted pointers before and after each operation. Stop on drift, partial publication, failed verification or CAS conflict. Inspect any inactive objects and repeat only after review. Never move a pointer to recover a partial upload.

1. After publication approval only, the entry point is `python -m scripts.local_acs5_initial publish` with `--repository --branch --stage --stage-id --workspace --authorization`. The exact confirmation is `PUBLISH/<owner/repo>/<branch>/<aggregate-id>/<package-sha256>/<stage-id>`. The pinned offline rebuild precedes writes. Review all physical source records and the aggregate after remote readback. Every accepted pointer must remain unchanged.
2. After independent activation review, the same module accepts `activate` with `--repository --branch --workspace --expected-old absent --authorization`. Confirmation is `ACTIVATE/<owner/repo>/<branch>/<aggregate-id>/<package-sha256>/absent`. Require the Local pointer alone to change. There is no succession mode.
3. During a separately approved future serving preparation, supply `--local-cycle` to the existing `jobs.monthly_refresh.serving_hosted` entry point before the serving plan is frozen. The accepted canonical record must reference the accepted Source Set for that cycle. The serving identity covers validation.cycle_id and validation.reporting_month. Existing snapshots lacking either field are ineligible. Do not replace an existing frozen plan. Serving promotion keeps its existing authorization.
4. After execution approval only, the same serving entry point accepts `--execute-local-for <accepted-serving-id> --local-cycle <cycle-id>` with `--repository --branch --workspace --git-sha --output --authorization-token`. Confirmation is `EXECUTE_LOCAL/<owner/repo>/<branch>/<cycle-id>/<serving-id>/<aggregate-id>`. Use read-only credentials and a separate report path. This mode excludes `--live`. Check inputs/resolution.json against the run manifest and inputs/binding.json. Archive the reviewed run separately. No catalog change or Census acquisition belongs here.

L-P2B remains open through review. L-P2C requires a separate decision.
