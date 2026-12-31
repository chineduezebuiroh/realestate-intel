# Annual Macro ACS historical succession

One run advances one product by exactly one ordinary vintage. The first acceptance case is
`census_acs1` 2025 with both ACS5 histories retained at 2024. For a later ACS5 release use
`census_acs5` and its next verified year. Never use this procedure to revise a parent,
bridge a new gap, expand geography, replace a changed provider schema or authorize Local data.

## Preconditions and distinct approvals

1. Confirm the ordinary release, variable definitions and units, exact governed geography
   membership, exclusions, omission receipts and Census correction notices. Stop on drift.
   A scheduled release confers no authority. Follow [provider evidence](acs_provider_evidence.md)
   and [physical acquisition](acs_historical_backfill.md) under separate evidence, acquisition
   and immutable registration approvals. Retain the exact reviewed provider JSON and original
   normalized acquisition pin. This adapter has no Census transport.
2. Use a full clean repository checkout, the reviewed project runtime, an isolated directory
   outside the repository and GitHub credentials with read access. Use one stable absolute
   journal path per request. Each invocation needs a fresh workspace and output file.
   Use the same artifact serialization environment on retries. Run from the repository root.
3. Generate the scope proposal. Review the exact predecessor, new acquisition, evidence hash,
   reviewer, range, prior gaps and unchanged configuration. Obtain independent owner approval
   for a **data-only** change adding this one object under its `authority_id` in `scopes` in
   `config/acs_historical_governance.json` on main. Leave both current pointers unchanged.
   The reviewer string alone confers no authority. Confirm the installed proposal exactly.

```bash
set -euo pipefail
tool=(python -m jobs.monthly_refresh.acs_annual_publication)
common=(--product "${PRODUCT:?}" --vintage "${YEAR:?}" --reviewer "${REVIEWER:?}" --evidence "${EVIDENCE:?}")
"${tool[@]}" scope "${common[@]}" --output "${OUT:?}/scope.json"
```

## Prepare and review

After scope approval, check out the matching main revision. Preparation reads the catalog and
verified packages, reconstructs the installed state and checks the new pin and observations.
UPDATE preserves all previous parents. The new acquisition creation time fixes the package clock.

```bash
common+=(--journal "$OUT/journal")
"${tool[@]}" prepare "${common[@]}" --workspace "$OUT/preparation" --output "$OUT/request.json"
```

Put the exact request at `config/acs_annual_reviews/<request_id>.json` on a same-repository
review PR against main. Check out its exact head for all remaining commands. The personal
owner must post a fresh unedited JSON issue comment on that PR. Include exactly these fields.

| Field | Value |
|---|---|
| schema_version | `acs_annual_publication_decision_v1` |
| repository | `chineduezebuiroh/realestate-intel` |
| request_id, acknowledgements | Copy both from the reviewed request |
| request_sha256 | `core.source_artifacts.hashing.sha256_json` of the full request |
| reviewed_pr, reviewed_commit | Integer PR number and full reviewed head SHA |
| decision | `authorize_exact_publication_only` |
| personally_reviewed_and_authorized | JSON true |
| authorship | `human_personal` |
| decision_rationale | Owner's nonempty rationale |

Save only `reviewed_pr`, `reviewed_commit` and the numeric `comment_id` in
`$OUT/locator.json`. A stale, edited or superseded decision blocks publication.

## Publish, recover and independently verify

Only after that decision use a credential with release, draft-list and catalog write access.
The publish action permits one exact physical release and one immutable catalog addition.
Verify uses a GET-only client with visibility of drafts. Preserve request, journal, receipts,
audit snapshots and both outputs. Neither action writes the registry.

```bash
common+=(--request "$OUT/request.json" --locator "$OUT/locator.json")
"${tool[@]}" publish "${common[@]}" --workspace "$OUT/publication" --output "$OUT/proposal.json"
"${tool[@]}" verify "${common[@]}" --workspace "$OUT/readback" --output "$OUT/verified.json"
cmp "$OUT/proposal.json" "$OUT/verified.json"
```

On an interrupted publication, rerun publish with the same inputs, review and journal, and
fresh workspace/output paths. The adapter checks numeric identities and remote bytes before
reuse. Never delete or replace a draft, asset, journal or receipt. Stop for unresolved create
outcomes, duplicate tags, missing pinned objects, concurrent changes or conflicting bytes.
Reconcile before any fresh approval. A lost registration response can be resolved from the
exact registered record and retained receipt. Verify alone cannot register anything.

## Separate installation and monthly reuse

Require a fresh owner decision on the verified proposal. Recheck main SHA, semantic registry
and catalog digests, old scope and state. Use a single expected-head registry-only change
containing the proposed `registry` object. Reject a changed base. Confirm its
`proposed_registry_sha256` and the exact delta of one retained state plus the selected
product's two pointers. Preserve all archived authorities and the compatibility grant.
Publication, review and verification never authorize this installation.

For historical compatibility replay use `ACSGovernance.verify_original_compatibility` with
the original authorization ID, report paths, exact original packages, original qualification
catalog and the historical checkout root matching the qualification code. The current main
loader still supplies governance. Keep the original consumer and validator byte-identical.
The later Local ZCTA request code does not qualify as historical input.

The ordinary hosted monthly path requires R1A (#338). It resolves the latest installed
acquisition into its exact historical state. Run only under independent monthly approval.
A new provider release, ambiguous binding or mismatched resume pin requires review.
Separate approval is required for family publication, cohort, serving and activation.

## Offline checks

```bash
python -m pytest -q tests/test_acs_annual.py tests/test_acs_2024*.py tests/test_acs_historical_materialization.py
```

On a checkout including #338 also run `tests/test_acs_recurring_cli.py`. The hosted reuse
test requires that implementation. The external August package test requires the retained
archive. Synthetic tests confer no production authorization.
