# R0 and R1A offline acceptance

The [refresh sequence](../regime_engine_roadmap.md#governed-refresh-sequence) authorizes offline engineering only. Keep August 2026 R3 as the control. Retain the accepted catalog, cycle, canonical, serving, Macro release and Local L-P1 identities in the [data closeout](../audit/august_2026_production_refresh_closeout.md), [Macro closeout](../audit/august_2026_macro_production_closeout.md) and [Local contract](../contracts/local_regime_production_v1.md). Do not rerun or overwrite those outputs.

## Execution trace and safety

1. The active `.github/workflows/monthly-refresh-production.yml` schedule runs normal mode at 02:00 UTC Sunday. `cohort.resolve_invocation` reads main. Zero eligible Redfin records means no work. One verified unconsumed record enables fan-out without an additional operator prompt. Multiple eligible records fail. The July and August records in the reviewed baseline are consumed.
2. Keep the next drop outside the eligible readiness ledger until explicit approval covers acquisition, candidate publication, registration and durable evidence writes. Check the ledger and in-flight runs before registration. If early registration is necessary, first obtain approval for a separate hold on fan-out. A manual promotion gate cannot prevent scheduled acquisition.
3. The master reuses validated same-cycle successes and selects governed reuse for ACS1 and ACS5. On a new cycle the existing metadata discovery must agree with the latest installed vintage. Otherwise stop for annual review. Preserve the original normalized snapshot commitment, membership, retrieval time and pin identity in a new cycle pin bound to the state and acquisition package. This does not verify current provider bytes or establish absence of same-vintage revisions. Review correction notices separately in R1B. Resume and replay require the exact existing reuse pin without rediscovery. Never reinterpret an old acquisition pin as reuse evidence. The manual [physical acquisition path](../contracts/acs_physical_sources_v1.md) remains separate and unauthorized.
4. Only a ready barrier exposes its ACS candidate IDs to `acs-family-resolution.yml`. Those identify single-vintage acquisitions. `acs_family_resolution.main` checks each against the latest member of its independently approved inventory. It resolves one verified physical package per current state through the catalog provider release ID. An explicit complete-state pair remains supported. Reject mixed, stale, missing, ambiguous or mismatched inputs.
5. Reconstruct from the exact acquisition and historical packages. Reuse matching accepted logical ACS bytes after independent validation. Never reacquire data or rematerialize physical history in this handoff. A changed pair requires separately authorized candidate publication and resolution storage. No acceptance follows from a candidate.
6. `cohort logical-plan` reads main governance and the catalog at that commit using a read-only client. It reconstructs ACS v3, binds acquisition identities to the plan and issues evidence. `cohort_plan_store` and promotion independently verify it. Storing the plan advances main. A later tip requires proof of the original snapshot on main and identical registry content. Reconstruct under current authority. An identical retry retains the first durable plan. Stop for conflicting evidence or a governance change. Pinned recovery authority cannot authorize new work.
7. Synthetic annual testing uses `acs_history.materialize` UPDATE with an exact current predecessor, separately approved expanded scope, complete retained prefix, new parent and independent 2020 ACS1 gap evidence. It simulates installation. Real succession still needs approved scope, authorized acquisition retaining its normalized input pin and provenance, physical publication, readback and reviewed atomic installation of complete states and current pointers. `acs_history_bootstrap_publication.py` is limited to the original bootstrap. The 2024 compatibility grant cannot approve another vintage. Do not dispatch the monthly cohort against a newly advertised vintage until this boundary is resolved.

## Isolated Mac gate

Use a clean detached checkout of the reviewed draft head and the project Python 3.11 environment with requirements, pytest and jq installed. Set `R1A_HEAD` and `R1A_TREE` to the reviewed commit and tree. Point `MACRO_ARCHIVE`, `MACRO_CONTROL`, `LOCAL_CONTROL`, `SERVING_DB` and `R1A_PACKAGES` at existing external read-only inputs. The package directory must contain the catalog asset filenames for all 35 retained acquisitions, two complete physical states and the accepted logical ACS TAR. Missing bytes block this gate. No download or reconstruction of missing inputs is permitted here.

```bash
set -euo pipefail
unset GITHUB_TOKEN GH_TOKEN CENSUS_API_KEY
export PYTHONPATH=. PYTHONDONTWRITEBYTECODE=1
test "$(git rev-parse HEAD)" = "${R1A_HEAD:?}"
test "$(git rev-parse HEAD^{tree})" = "${R1A_TREE:?}"
git merge-base --is-ancestor 7f4f4732dc7363c1d23796998d220727cf5b72a3 HEAD
test -z "$(git status --porcelain)"
command -v jq
git diff --exit-code 7f4f4732dc7363c1d23796998d220727cf5b72a3 HEAD -- config regime artifacts
export R1A_PACKAGES="${R1A_PACKAGES:?}"
test -d "$R1A_PACKAGES"
test "$(shasum -a 256 "${SERVING_DB:?}" | cut -d' ' -f1)" = 2b488806cdaaa86a9945d600fb1e3d4ff5e78b8348a00f66c1e321307479136c
python -m pytest -q -rs -p no:cacheprovider tests/test_acs_recurring_cli.py
python -m scripts.accept_visualization_august --archive "${MACRO_ARCHIVE:?}" \
  --macro "${MACRO_CONTROL:?}" --local "${LOCAL_CONTROL:?}"
test -z "$(git status --porcelain)"
```

Require zero skips and failures, exact R3 resolution, twelve physical and ten logical/direct members including independent FRED unemployment, all ten accepted source IDs and unchanged frozen control hashes. Archive the reviewed commit, tree, environment versions and command output separately. The test extracts only into pytest temporary storage and simulates GitHub authority and the pre-consumption readiness state in memory. It checks Source Set construction without production writes. The visualization checker reads persisted results without scoring. Neither establishes live acceptance.
