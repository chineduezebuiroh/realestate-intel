# Local ACS5 governed input boundary — draft

The existing catalog's ACS physical products are parents of a single Macro logical ACS family. Its resolver rejects geographies outside the physical Macro contract, and the production Source Set contains that logical output rather than an independent ACS5 source entry. Adding ZCTAs to the shared `include_census` flag or silently introducing a second ACS parent would affect ACS1, Macro resolution, physical completion, canonical assembly and accepted catalog pointers. It would also conflate native ZCTA identities with ZIP markets.

The bounded implementation in this draft treats the accepted Local ZCTA artifacts as an explicit serving component bound to an exact serving snapshot and approved geographic acceptance. The input binding is a content-addressed manifest, not a second artifact catalog or an accepted pointer. It reuses the existing immutable source-artifact, receipt, physical-state and ZIP/ZCTA verification routines; no observation is rewritten or reacquired. Exact binary-float semantic hashes bind canonical inputs, native geography lineage, derived inputs and explicit omissions. The L-P1 runner can consume a verified binding and rechecks its source identities and composed content before using the existing Local engine. The legacy verified-supplement interface remains available and unchanged.

`sources.census_acs.local_zcta_batch.plan_governed_local_cycle` provides a deterministic offline monthly reuse decision and a non-executable future-vintage preflight. Unchanged annual data is referenced by its immutable inventory identity. A new-vintage preflight requires an explicit reviewer, acceptance identity, provider-geography evidence hash and individually approved native mappings; same-code identity is not automatic approval. This does not claim provider readiness or authorize an acquisition, activation, publication, full refresh or catalog advancement.

The offline source-transport stage packages each existing physical artifact unchanged with the shared source-artifact publication package builder, and packages the inventory, approved mapping, acceptance, original evidence archive, binding and receipts using the existing object-package builder. A pure registration helper validates existing publication receipts through the shared catalog contract and returns a proposed catalog with only immutable source records added; accepted pointers remain byte-for-byte unchanged. A catalog-backed materializer resolves only exact immutable `census_acs5` source records, checks their package and content identities, extracts with the shared source-package verifier, and rechecks evidence and the physical inventory. It neither writes a catalog nor advances a pointer. The evidence bundle is currently supplied as an explicitly hashed package; it is not yet a cataloged Local aggregate object.

## Outstanding implementation gate

This draft does **not** yet integrate a new ZCTA aggregate source partition into the existing monthly orchestrator, catalog activation or serving Source Set, and it does **not** implement future-vintage acquisition/artifact construction. The current experimental artifact validator and batch provider contract are limited to 2011–2024. The future preflight is deliberately marked blocked; it is not a production activation path. A follow-up must extend those existing governed workflows and contracts under explicit review, including provider-vintage evidence, independently approved geography mappings, source-family isolation and pointer/CAS semantics. No full L-P2 acceptance or operational authorization is implied by this draft.

## Read-only Mac validation

The accepted inputs are Mac-local. From a clean checkout of the reviewed draft head, run the following. It verifies the existing 14 artifacts, 23 receipts, 2,897 physical observations and 55 explicit income omissions using the existing acceptance machinery; it compares canonical source, derived input, native lineage, geography cohorts and eligibility against the pinned L-P1 run. The output file is exclusive and must not exist.

```sh
PYTHONPATH=. python -m scripts.validate_governed_local_acs5 \
  --db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --root artifacts/local_acs5_experimental/lacs2c_august_r3_v1 \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --production artifacts/local_regime_production/runs/local_production_august_2026_r3_v1 \
  --output artifacts/local_acs5_governed/lp2_august_r3_binding.json
```

No scoring, refresh, catalog write or source acquisition occurs. To use a validated binding in a future separately authorized Local run, pass its path as `--input-binding` to the existing Local production runner along with all its existing explicit inputs. The runner revalidates the binding against actual source content; this flag does not activate a catalog or waive any downstream gate. Fixture tests are not Mac-local evidence.

An offline reuse preflight for a subsequent month can be prepared without provider or catalog access:

```sh
PYTHONPATH=. python -m scripts.plan_governed_local_acs5_cycle \
  --binding artifacts/local_acs5_governed/lp2_august_r3_binding.json \
  --target-month 2026-09 \
  --output artifacts/local_acs5_governed/lp2_2026_09_preflight.json
```

The preflight records the prior immutable inventory and requires a separate provider-readiness check. A new serving snapshot requires a newly verified binding; this command does not assert that the prior serving snapshot is current. It is not wired into the production monthly workflow.

After the read-only binding validation above succeeds, the existing 14 physical artifacts and their evidence can be staged locally without publication. The stage directory must not exist:

```sh
PYTHONPATH=. python -m scripts.stage_local_acs5_sources \
  --root artifacts/local_acs5_experimental/lacs2c_august_r3_v1 \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip \
  --binding artifacts/local_acs5_governed/lp2_august_r3_binding.json \
  --output artifacts/local_acs5_governed/lp2_source_staging
```

Catalog-backed materialization is implemented for exact source records that already exist in a validated catalog, using a caller-supplied exact-URI resolver map and explicit expected stage and binding identities; it does not create those records. See `python -m scripts.materialize_local_acs5_sources --help`. Do not register or activate records in this gate.
