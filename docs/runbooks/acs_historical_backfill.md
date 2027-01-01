# ACS historical physical acquisition — Phase A

This tool acquires bounded, independent, ordinary ACS1 or ACS5 single-vintage
parents. It does not approve historical governance, bootstrap a state, resolve a
family, plan a cohort, activate a catalog pointer, promote canonical/serving
objects, or run Macro. The default is read-only inventory/preflight. The manual
workflow has no schedule or workflow-call trigger. Do not dispatch it as part of
implementation review.

## Call graph

```text
manual workflow: preflight (contents:read, actions:read)
  acs_backfill.main -> repository_identity + main code/config authority
    -> GitHubCatalogCAS.read -> GitHubReleaseArtifactResolver.resolve
      -> reconcile (validate parent manifest, rows and exact package)
    -> historical.validate_evidence (including exact omission receipts) -> make_plan -> plan.json
manual workflow: authorize (contents:read, actions:read)
  main -> recheck main authority and inventory -> authorize(exact reviewed plan_id)
    -> separate authorization.json + unchanged plan.json in run artifact
manual workflow: execute (contents:write, actions:read)
  download successful main authorize-run artifact -> verify run + immutable ZIP digest
    + exact archived plan/authorization equality + hosted execution context
  execute_batch (sequential, at most five vintages, stop at first failure)
    -> recheck main code/config/gap and scoped inventory
    -> verified package reuse -> publication_result -> governed_record -> cycle-result store
    OR execute_product
      -> discover_persist_execute -> exact_pin -> live acquire_snapshot or authorized verified replay
        -> historical.validate_snapshot -> snapshot_to_pin -> FencedPinStore
      -> checked retrieval on resume -> verify_member_bytes
      -> historical validation -> acs_monthly.candidate (stable pin timestamp/code)
      -> exact_publish -> existing publish_candidate
        -> deterministic package -> GitHub release prepare/upload/verify/finalize
        -> FencedPhysicalCatalog (existing ACS main-ref fence) -> resolver verification
      -> publication_result -> governed_record -> FencedResultStore
```

`historical.preflight` is an independent, injected-transport provider reader:
exact discovery dataset -> exact variables endpoint -> exact requested geography
responses -> complete variable/member accounting. It has no implicit HTTP
transport. Unit fixtures never contact Census. The hosted default consumes
previously reviewed provider evidence from a repository JSON file; it never
fetches Census data merely to produce an inventory plan.

## Verified provider capture for one annual refresh

This opt-in mode accepts one complete, successful, single-vintage ACS1 or ACS5
archive. Leaving `capture_review` blank selects the original live preflight.
There is no switch on timeout, expired artifact, missing body or failed replay.
A transport failure is never a provider omission. An observed empty geography
204 needs its exact receipt. Both metadata responses must be valid 200s.
All 223 governed geographies, 10 exclusions, two variables per request and
every response hash must reconcile before a pin can be written. These counts
come from the existing capture contract. No request count or retry history can
compensate for a missing member. Partial batch review and combined evidence
remain ineligible for this acquisition mode.

### Preserve and review before planning

1. Obtain separate approval for preservation. Keep the **original ZIP bytes**
   from the exact successful main workflow run. Compare their SHA-256 to the
   GitHub artifact digest. Run the existing offline batch verifier as described
   in [the provider runbook](acs_provider_evidence.md). Retain its complete
   `verification.json` and adopt its unchanged annual evidence file at
   `config/acs_backfill_reviews/provider-<acs1-or-acs5>-<year>.json`.
2. Under that preservation approval, use the repository's immutable GitHub
   Releases storage. Prepare a draft tagged `acs-provider-capture/<zip-sha256>`
   with exactly one uploaded asset named `acs-provider-evidence.zip`. Verify the
   downloaded asset against the original digest before finalizing. Require the
   published release API to return `immutable=true`, `draft=false`, and the
   matching asset digest. Record numeric release and asset IDs. Stop on a tag
   collision, mutable release, missing digest or byte mismatch. Never replace
   an asset, rezip extracted files or register this evidence as a source parent.
   The acquisition adapter uses the existing GitHub asset downloader read-only.
   It cannot create releases for preservation.
3. Inspect the exact Actions run attempt, job and artifact while available.
   Preserve the successful **Capture and validate exact provider evidence**
   step's UTC start and completion timestamps in the reviewed input. Completion
   is the retrieval timestamp for this annual snapshot. The interval includes
   validation and describes the step as a whole. No individual response times
   are implied. The first local snapshot materialization time is persisted
   separately in the pin and reused for candidate creation on retries.
4. Review the exact product and vintage against Census release notices,
   errata, user notes and replacements. Record sources, applicability to both
   variables and geography coverage, and any limitations in `basis`. Age alone
   never invalidates a historical observation. Reassess stale reviews before
   authorization and whenever new information appears. For uncertainty or
   applicable corrections, withdraw eligibility in the current review on main
   and stop. A replacement needs separate governance. Changing or removing
   the review blocks subsequent fenced writes. Never edit an issued plan or
   change the source of an existing pin.
5. Through normal review, adopt one JSON file at
   `config/acs_backfill_reviews/capture-<source_id>-<year>.json`. Use this
   structure, replacing the empty verification object with the complete
   verifier report and every illustrative value with reviewed evidence.

```json
{
  "mode": "verified_provider_capture",
  "verification": {},
  "attempt": 1,
  "job_id": 100,
  "release_id": 101,
  "asset_id": 102,
  "started_at": "2024-01-10T10:00:00Z",
  "completed_at": "2024-01-10T10:03:00Z",
  "freshness": {
    "provider_release_id": "acs/acs5:2022",
    "corrections": "none_applicable",
    "eligible": true,
    "reviewed_at": "2024-01-11T10:00:00Z",
    "reviewer": "reviewer-login",
    "basis": "Reviewed release and correction references with applicability findings"
  }
}
```

### Authorize and recover

For a separately approved manual preflight select the source, one year,
`batch_size=1`, the adopted `evidence_file` and the canonical `capture_review`
path (CLI `--capture-review`). Compare the full plan's capture object, report,
eligibility, inventory, snapshot hash, code and runtime against the review.
Preflight and first authorization check the original Actions metadata and
replay the immutable release. Complete those steps before Actions metadata
expires. No automatic preservation, approval or execution occurs.

Adopt the new plan on main, then use the ordinary separate authorize workflow.
The action must be `acquire_verified_provider_capture`. The content-addressed
plan binds all input coordinates and freshness. A previous live authorization
cannot be reused. Execution takes only the exact plan ID and authorization run
under separate approval. The existing main authority, CAS, pin, immutable
publication and result checks still apply. No downstream pointer is advanced.

On interruption, reconcile inventory and any exact release before retry.
First pin creation and snapshot restoration always require full replay from
the immutable capture release. A finalized source release without registration
still requires replay. Execution trusts the verified authorization for hosted
provenance and independently checks the bytes it uses.

Result-only recovery can proceed without the capture asset. Reauthorization
and execution must resolve exactly one verified catalog parent for the same
cycle and validate the immutable package against the exact plan and durable
pin, including package digest, lineage, code, configuration and creation time.
A mismatch stops recovery. This route can only persist the governed result.
It cannot recreate a pin, publish a release or register a catalog record.

If authorization expires after pinning, reauthorize the **same** reviewed
plan against the durable pin, unchanged review and adopted evidence. The
archive is still required unless the verified result-only path applies.
Each write fence reads the current main review and rechecks repository
authority and inventory. These mutable approvals can be withdrawn even
though the verified input bytes are fixed. Release creation, upload and
finalization each have a separate check. GitHub cannot atomically couple a
Release request to a main ref check. If main changes during a request,
reconcile any staged or finalized release before proceeding.

If no pin exists and original hosted provenance cannot be verified, stop for
review. A changed code identity or review requires new planning and explicit
reconciliation of any earlier durable state. Never reuse a different cycle's pin.

### Local acceptance and deferred work

From the repository root in the project Python environment with test dependencies
installed, run these commands without a Census key or GitHub write credentials.

```bash
python -m pytest -q tests/test_acs_capture_input.py tests/test_acs_backfill.py tests/test_acs_provider_evidence.py tests/test_acs_backfill_runtime.py
git diff --check
```

The tests synthesize annual archives for both products, use fixture GitHub
storage and check recovery, corruption, omissions, provenance and pointer safety.
No real capture is required. Deferred roadmap items are incremental provider
retrieval with durable checkpoints and credential-safe per-attempt transport
diagnostics (timeout subtype and elapsed time without URLs or headers).

## Preflight and review

For separately authorized bounded hosted provider observation capture, see
[ACS provider evidence](acs_provider_evidence.md). Its output remains a review
candidate; main evidence adoption, planning and acquisition authorization are
distinct boundaries.

1. Use the Cloud checkout of `chineduezebuiroh/realestate-intel`. Verify baseline
   `282ba2d4dcb0fa18d1e945fc5f3cb16957d9da32` is an ancestor. Hosted execution code
   and authority must originate from main.
2. Select one exact `census_acs1` or `census_acs5` and one to five unique years
   (2005–2100 input bounds are syntax bounds, **not** provider availability).
   There is no latest-year discovery fallback in historical execution.
3. Prepare official provider evidence separately, only when provider reading has
   been authorized. Use `sources.census_acs.historical.preflight` with an injected
   transport, `geography_plan()` and the exact year. Credentials belong solely to
   transport parameters; never place them in a URL or evidence. The result is
   keyed by its year in an evidence JSON map, for example `{"2019": <result>}`.
   Store reviewed input at `config/acs_backfill_reviews/<safe-name>.json` through
   a separately reviewed change. Hashing alone does not authenticate provider
   evidence: reviewers must verify official provenance, exact URLs and facts.
4. A manual `preflight` run uses read-only GitHub authority, with an optional
   `evidence_file`. Without official evidence, missing acquisitions retain an
   explicit verification requirement and cannot be authorized. Download the
   `acs-backfill-preflight` artifact and review `plan.json`.
5. Review **every** parent identity, package hash, vintage, geography, variable
   accounting, exclusion, official dataset identity, code/configuration identity
   and verification requirement. Never choose a convenient parent when multiple
   acquisition IDs exist for the same year. An inaccessible parent is unknown,
   not missing. A known gap can only be read from an existing main-approved
   `ACSGovernance.scope`; this tool has no approval writer.
6. Put the exact reviewed plan in a safe review JSON path on main via the normal
   external review process. Do not edit it after hashing. Review files are not
   executable configuration; changes to them do not change code identity.

CLI planning (only when separately authorized to read GitHub):

```bash
python -m jobs.monthly_refresh.acs_backfill \
  --source-id census_acs1 --vintages 2019 --batch-size 1 \
  --evidence config/acs_backfill_reviews/provider-2019.json \
  --workspace /tmp/acs-preflight --output /tmp/acs-plan.json
```

The command defaults to preflight; it has no publication or provider-acquisition
path. Hosted planning requires checked-out main HEAD. New untracked Python files
are included in local code identity for review; production uses reviewed tracked
code. Dynamic pin, catalog, and result writes do not invalidate code identity.

## Separate authorization and execution

Run manual `authorize` with the safe `plan_file` and its complete `plan_id`.
Authorization rechecks scoped inventory, code and main configuration. It writes
no production state. It produces `acs-backfill-authorize`, containing unchanged
plan bytes and a distinct authorization binding plan, repository identity, actor
and the selected action (`acquire_physical_only` for live retrieval).

Run manual `execute` only after explicit acquisition authorization, providing
that successful authorize run's ID and the exact reviewed plan ID. The workflow
uses the named artifact from that run. The CLI verifies successful main-branch
workflow-dispatch provenance, actor, authorization-run code and repository/workflow identity.
It independently reads that run's unique, unexpired authorization artifact,
verifies its immutable ZIP SHA-256, safely parses exactly two JSON members, and
requires exact semantic equality with the supplied plan and authorization.
Rehashing a modified plan or naming a successful unrelated run grants no rights.
The write CLI always requires the dedicated main workflow context; removing or
setting `GITHUB_ACTIONS` cannot disable authorization verification. Product,
vintage, evidence and batch overrides are rejected on authorize/execute. Input
values are passed through environment variables, quoted arguments or a Python argument
list; review paths forbid traversal and symlinks. Only execute receives the
Census secret or contents write permission. There is no force/overwrite option.

New backfill plans and authorizations use v2 and bind the versioned ACS-only
runtime profile described in [the runtime contract](../contracts/acs_backfill_runtime_compatibility_v1.md).
Exact Python executable and installed RECORD hashes are per-run observations,
not cross-run equality requirements. Every identity check still verifies the
actual interpreter against the allowed profile, exact approved wheel hashes,
installed wheel payloads, and local installed-file integrity. Unapproved runtime
or package changes fail closed. No compatible runtime authorizes regeneration
of an old immutable acquisition. All old v1 plans remain archived and cannot be
used for new execution under v2; generate/review a new plan after this change is
merged and obtain a separate successful authorization run.

Execution independently verifies content hashes and authority; main ancestry is
insufficient if code or governed configuration changed. It rejects incomplete
GitHub comparison evidence. Main code/configuration/gap authority is checked
before inventory, pin persistence, publication and result persistence. Catalog
CAS and immutable pin/result stores retain their existing collision semantics
and paths/schemas. Physical pin, catalog and result writes now reuse PR #281's
single-parent Git tree/commit fence and update main with `force=false`. A main
advance between authority validation and ref update rejects the write without
rebasing. Scoped reconciliation is rechecked before acquisition/build/publication
and at every main-tip fence. Catalog registration independently rejects competing
same-product/vintage acquisition IDs, including concurrent monthly acquisitions.
This is not a new multi-object transaction: a concurrent remote policy change
may leave a staged immutable release or orphan Git objects, but cannot advance
the corresponding authoritative main record. Resume only under the same valid
reviewed identity. No historical approval capability or registry is created. The fenced source
stores reject writes outside the plan's product/vintage/cycle scope; catalog
registration explicitly forbids source-set, canonical and serving object types.

Each cycle is `acs_backfill__<source>__<year>__<hash-of-plan-id>`. A different plan
gets a different isolated cycle. A batch runs sequentially, stops on its first
failure, and returns no successful result for an unfinished vintage. Completed
vintages remain recoverable by the same plan. Do not create a new plan just to
bypass a failed immutable identity.

## Historical validation and unresolved facts

Ordinary datasets must have exact components `["acs", "acs1"]` or
`["acs", "acs5"]`, the requested vintage and an exact Census dataset identifier.
Provider identifiers are opaque: they may differ from the API endpoint, but then
must carry an exact official advertised `accessURL` for that product/vintage.
Any advertised variable/geography links must also agree exactly; no ID naming
convention or substring confers compatibility. Ambiguous ordinary discovery
entries fail even if only one has plausible endpoint metadata. Experimental ACS1 substitutes, duplicate dataset identities and substring
matches fail. Each selected historical variable must have label, concept and
numeric predicate metadata. Response header names must be exactly NAME, both
physical variables, and requested geography columns; order may vary. Missing,
extra or duplicated columns fail. Returned state/county/us/metro codes must
match the request. All planned members and variables must be accounted for once.

Provider nulls (`null`/JSON null), the existing three physical-contract sentinels,
and observed empty-body HTTP 204 member responses require explicit
`acs_historical_omission_evidence_v1` receipts. Every receipt binds exact
source/product/vintage, canonical geography, variables, safe request URL, HTTP
status, classification and decoded response SHA-256; its full semantic identity
is hashed. The reviewed preflight and receipt IDs are also bound into the existing
snapshot pin evidence. Canonicalization omits only documented unavailable cells
or members, preserving unequal geography coverage without synthesis.

A receipt is a recorded acquisition observation, **not** an eligibility claim,
whole-vintage gap or governance approval. The inherited snapshot status name
`provider_ineligible_no_content` is retained for compatibility; the historical
receipt/accounting classification is explicitly `provider_no_content`. The
historical transport checks actual status and requires an empty body for 204.
Request/transport failures, non-200/204 statuses, parsing/schema failures,
missing responses/headers, invalid/unknown sentinels and undocumented omissions
cannot be converted into receipts. Missing variables in response headers remain
schema failures even when an omission receipt is supplied. Metadata endpoints
require 200; a 204 there cannot substitute for provider identity/variable evidence.
Current monthly behavior is unchanged.

No historical threshold, geography crosswalk, missing variable replacement or
experimental-year compatibility is invented. PR #281 explicitly keeps
geography-specific absence as acquisition evidence rather than a whole-vintage
gap, so offline fixture implementation is compatible. Whole-vintage/all-metric
absence still fails closed and needs separately approved gap governance. This
implementation creates only synthetic test fixtures; it approves no actual
production omission evidence or whole-vintage gap (including ACS1 2020).

A snapshot must match the persisted physical source/product/vintage. The pin
binds byte hash, request identity, membership and retrieval timestamp. Execution
also compares complete response identity with the reviewed preflight; later
provider changes require a new review before pin persistence. Resume requires
the exact persisted bytes, not new compatible-looking provider values.

## Publication failure and recovery matrix

| Boundary or failure | Behavior and operator recovery |
| --- | --- |
| Before durable pin | No candidate publication occurs. Retry original plan using only its authorized input mode and compare reviewed evidence. No artifact identity was published. |
| Pin written, response lost | Resume reads the immutable pin, never rediscovering a newer vintage. Restore/retrieve exact original snapshot bytes. |
| After pin, before release | Build with pinned materialization time for capture or retrieval time for live as `artifact_created_at`, reviewed code commit and bound configuration. Exact package bytes must match across retries. |
| Release created, preparation response lost | Retry exact tag through the common publisher; never create an alternate identity to escape conflict. |
| Partial upload or upload response lost | Download existing exact asset and compare SHA-256. Exact bytes reuse; incomplete/different bytes block recovery. Preserve remote release and compare original package/member hashes. |
| Finalized release, no catalog | Retry identical package through common publisher; remote verification precedes catalog CAS. Finalized releases are not overwritten or deleted. |
| Catalog/main-ref CAS conflict | Single-parent `force=false` update rejects concurrent main advance. Re-read authority and catalog on retry; do not rebase. Exact registered identity is reusable; a different record/package fails closed. No pointer is advanced. |
| Catalog registered, no cycle result | Reconcile and resolve the verified package. Compare remote lineage pin, cycle, code, config, creation timestamp and package identity; persist the common governed result without fetching provider data. |
| Existing verified package/result | Resolve exact package and revalidate immutable facts. Result store treats exact semantic repeats as no-ops; contradictory result identity collides. |
| Existing artifact ID, different package bytes | Stop with artifact ID/local package hash diagnostics. Never accept equality of data/content hash as equality of package bytes; preserve the remote object. |
| Provider drift on resume | Raw pin hash mismatch stops before publication; restore the originally pinned snapshot. A new year or approximate replacement is prohibited. |
| Multiple existing parents | Explicit conflict; independent review must reconcile identities. No automated winner. |
| Historical geography variability/204 | Only an exact reviewed receipt for an observed empty 204 can omit that requested member. Undocumented absence is a verification requirement. No synthesis, eligibility inference or fallback year. |
| Missing metric/metadata | Missing headers/metadata fail; null/sentinel cells require exact explicit receipts and complete accounting. |
| Invalid provider response | Malformed shape, wrong geography, duplicate/unexpected headers, invalid/nonfinite/unknown sentinel values fail before pin publication. |
| Governance/code/configuration drift | New review required; stop remaining batch members and retain immutable published facts for diagnosis. |
| Inaccessible catalog/package/provider | Stop or classify unknown, never convert access failure to absence. |
| Secret-bearing transport errors | Only typed, allowlisted historical request diagnostics survive the CLI wrapper; no URL, parameter map, header, body, credential or original exception is recorded. |

The generic artifact ID excludes `artifact_created_at`, while manifest/package
bytes include it. Phase A fixes this specifically for historical acquisition by
using the immutable pin timestamp and rejects existing mismatched package bytes.
Generic publication schemas and current monthly timestamps remain unchanged.
Library/dependency encoding changes that prevent identical package rebuilding
must fail closed; verified remote package reuse is preferred once cataloged.

## Offline review and Phase B handoff

Run fixture tests with outbound network connections disabled:

```bash
PYTHONPATH=. pytest -q tests/test_acs_backfill.py tests/test_acs_c_physical_integration.py \
  tests/test_acs_historical_materialization.py tests/test_acs_boundary_hardening.py
```

Additional existing smoke coverage includes 170 (Release transport/CAS), 195
(durable inputs), and 196 (BPS hosted registration). Run the full `tests` suite
and `git diff --check`. Do not use live verification scripts or production
acceptance fixtures. `tests/fixtures/census_acs_historical/provider.json` contains
synthetic response metadata/geographies, not claims of official historical facts.

The preceding feasibility report is not in this checkout; the matrix above
covers the failure modes explicitly supplied in the implementation request.
Compare against the original report before approving completeness of its matrix.

Phase A omission support is implemented and pressure-tested offline. Lack of
live official observations is an operational prerequisite, not an implementation
or PR #281 contractual blocker.

Phase B must separately establish approved historical product scope and official
gap evidence, retain reviewed acquisition omission receipts, reconcile all acquisition parents, and feed verified
immutable inventory into PR #281's existing governed materialization contracts.
It must separately authorize state acceptance, family resolution and downstream
promotion. Phase A success does not authorize any of those steps. Retain exact
plans, authorizations, pins, packages, catalog records and cycle results as the
handoff evidence. Nothing in this implementation performs production bootstrap.


## Historical transport recovery and acquisition deadline

Live historical acquisition uses at most **three total attempts per logical request**.
Only connection failures, timeouts and HTTP **429, 500, 502, 503, 504** are retried.
Backoff is 1 then 2 seconds; numeric or HTTP-date `Retry-After` may increase that
wait to at most 10 seconds. Invalid, negative or nonfinite header values cannot
extend the bound. Redirects are not followed: 3xx responses fail permanently,
matching the evidence-capture endpoint boundary and avoiding hidden requests.
HTTP 400/401/403/404 and all other unlisted statuses are not retried. TLS/certificate
errors, malformed JSON/payloads, metadata mismatches, invalid 204 bodies and
reviewed snapshot drift also fail without retry. Valid empty 204 behavior and
existing omission, metadata, snapshot, pin and publication validation are unchanged.
No reviewed-snapshot fallback is introduced.

Each vintage has one **900-second wall-clock acquisition deadline**, covering all
geography requests, decoding, output construction, retry waits and `Retry-After`.
There is no reset per request or retry. Connect and read inactivity timeouts are
each capped at 30 seconds and half the remaining budget. A wait that cannot fit
is rejected; late responses cannot proceed to snapshot validation or pinning.
Socket timeouts alone do not stop an indefinitely trickling body, so a POSIX
`ITIMER_REAL` alarm interrupts in-flight acquisition as well. It is installed only
on the main thread with no existing real-time timer, and the original handler is
restored on every exit. Unsupported contexts fail closed as
`deadline_unavailable`; they do not silently acquire without a deadline. These
requirements match the existing Ubuntu GitHub Actions Python entry point. Five
vintages therefore have at most 75 minutes of acquisition time; control-plane and
publication work are separate. The alarm does not wrap publication or weaken CAS.

`HistoricalAcquisitionFailure` logs only these trusted fields: source/product,
vintage, logical request ordinal (retries do not increment it), request kind,
configured geography ID or null, fixed category, integer HTTP status or null, and
attempts consumed. Dataset/variables requests, if used by the transport, are
identified separately and carry no geography ID; ordinary historical acquisition
continues to make its existing geography requests without adding discovery calls.
The historical wrapper and backfill CLI preserve this typed message in the
Actions traceback, suppressing the original exception chain. No raw exception
text, URL, request parameters, headers, credentials or provider body are logged.

Categories distinguish `connection`, `timeout`, `http_status`, `tls_failure`,
`invalid_json`, `invalid_payload`, `invalid_no_content`, `invalid_response`,
`metadata_mismatch`, `credential_unavailable`, `request_identity`,
`deadline_exhausted`, `deadline_unavailable`, and fixed generic
`transport_failure`/`acquisition_failure` fallbacks. Geography IDs come only from
the governed request plan. A failure remains a failure, never evidence of absence.
An unrecognized error outside the historical adapter retains the fixed redacted
CLI fallback. A sanitized timeout or 503 diagnoses only that request failure;
it does not prove the cause of the earlier opaque ACS5 B2 failures.

### Post-merge ACS5 B2 recovery (separate future actions)

Changing `historical.py` / `acs_backfill.py` changes the bound production code
identity. The old B2 plan `...__ba06f0384549ae1b501c62e957bf496854c46e4be6938b695d48651232349563`
and authorization run `38956749622` **cannot authorize this implementation**.
Dependencies, Python selection, governed runtime configuration, evidence and
geography scope are unchanged. No serialization runtime change is required by
this patch, but each hosted plan still binds and verifies the actual Python
executable and installed library RECORD/file hashes; later drift must fail closed.

1. Externally review and merge only this transport change. Preserve the existing
   adopted ACS5 B2 evidence map unchanged; do not recapture provider evidence.
2. Separately dispatch the existing read-only preflight against merged main:

   ```sh
   gh workflow run acs-historical-backfill.yml \
     --repo chineduezebuiroh/realestate-intel --ref main \
     -f action=preflight -f source_id=census_acs5 \
     -f vintages=2018,2019,2020,2021,2022 -f batch_size=5 \
     -f evidence_file=config/acs_backfill_reviews/provider-acs5-2018-2019-2020-2021-2022.json
   ```

3. Download `acs-backfill-preflight`, verify/review its **new** plan ID, runtime,
   evidence and current scoped inventory, then adopt its exact unchanged bytes
   on main at `config/acs_backfill_reviews/plan-acs5-b2-transport-recovery.json`
   through a separate plan-adoption review. No new ID is generated in this patch.
4. After separate authorization approval, dispatch existing `action=authorize`
   with that `plan_file` and its full new `reviewed_plan_id`. Preserve and verify
   the resulting `acs-backfill-authorize` artifact and authorization run ID.
5. Only after separately authorized execution approval, dispatch existing
   `action=execute` with the same new `reviewed_plan_id` and new
   `authorization_run_id`. Old IDs are not substitutes. Retain all runtime,
   inventory, exact snapshot, pin, package, publication and accepted-pointer gates.
6. Independently verify successful physical release bytes/catalog records and
   unchanged accepted August pointers. If acquisition fails, inspect only the
   sanitized category/context; do not repeat opaque retries or loosen checks.

These are future operational boundaries. This implementation performs no
preflight dispatch, plan generation, authorization, acquisition or production write.

### ACS1 2010–2011 metadata compatibility and B5 recapture

Original B5 run `39119739109`, artifact `12132894861`, ZIP SHA-256
`0a6f2e5424e72866b2341e051caa361fbd26833f32d8392de52b523b35f486c4`,
contains HTTP 200 valid JSON metadata for both failed years. The configured
`B01003_001E` and `B19013_001E` objects omit `concept`; validation previously
failed first at B01003. B25077 is not a configured recovery metric.
The exact selected objects and original response receipts for 2008–2012 are
preserved as an offline test fixture, not as adopted provider evidence.

Only ordinary `census_acs1` 2010 and 2011 may omit `concept`, and only when the
configured variable key, numeric predicate type, nonempty label and exact Census
group are present. An explicitly null/empty concept remains invalid. Other
products/years still require concept. Metadata is returned unchanged; no concept
is inferred or synthesized. Exact dataset/year binding, geography, values,
omission receipts, snapshot equality and authorization checks are unchanged.

After external review and merge of this compatibility change, capture only the
two failed years (do not dispatch before merge):

```sh
gh workflow run acs-provider-evidence.yml \
  --repo chineduezebuiroh/realestate-intel --ref main \
  -f source_id=census_acs1 -f vintages=2010,2011 -f batch_size=2
```

Preserve the original failed batch and its false validation status. Verify it
with the existing offline batch verifier, original source/run/artifact/commit/
ZIP hash, all five years, and `--failed-vintages 2010,2011`; adopt only original
2008, 2009 and 2012 candidates. The incomplete original 2010/2011 captures contain
no geography observations and cannot be repaired or promoted into evidence.
Verify the new two-year ZIP independently with its own exact capture commit,
run/artifact IDs and hashes. Accept each year only after all 225 responses,
223 members, ten exclusions and all 446 metric classifications validate.
Transport failures, missing headers and unsupported geography errors are not
provider-no-content receipts or automatically approved gaps.

The existing `combine_reviewed_evidence` interface accepts independently verified
same-product/year-keyed evidence from different runs and capture commits when
governed configuration matches. Combine the three old successes with the two new
successes, rejecting overlap and incomplete coverage. Keep each annual file
unchanged and retain each original run, artifact, archive hash, capture commit,
capture ID, manifest hash and snapshot hash in the combined provenance record.
The combined review map is newly serialized and must not be described as an
original single-run aggregate or relabeled with one common capture commit.

B4's original successful archive remains independently reviewable; B4–B7 may
still share one coordinated evidence-only adoption PR after independent archive
verification. This compatibility PR does not adopt evidence. Existing B4/B5
successful evidence bytes and hashes are unchanged. No provider recapture is
required for those successful years merely because code changed.

Changing `sources/census_acs/historical.py` changes the bound production code
fingerprint. Subsequent acquisition plans must be generated after merge using
this reviewed implementation and separately adopted and authorized. An old
plan/authorization cannot authorize the new code; do not edit an existing plan
or evidence to manufacture compatibility. Later B4–B7 plans, authorizations and
physical executions remain independently governed.

Compatibility validation: 365 relevant offline regression tests passed. Both
original archives were verified before and after the change using the existing
batch verifier. B4's five successful candidates and B5's three successful
candidates, aggregate files and original verification provenance remained
byte-for-byte/semantically unchanged; the two failed B5 years remained excluded.
All five original full variables responses passed the revised metadata validator
without modifying provider objects. No workflow was dispatched by this change.
