# Experimental Local ACS5 ZCTA supplement

This contract prepares an experimental input for Local review. The accepted August R3 database, production catalogs, ACS1/BPS eligibility, L-B0 configuration, and all production artifacts remain unchanged. The existing Redfin ZIP identities and the full Local universe remain authoritative for Local observations. Census ZCTA observations are stored as distinct `zcta_NNNNN__2010` or `zcta_NNNNN__2020` identities. A same-code relationship is an explicitly disclosed experimental proxy, not geographic equivalence. Income is nominal for the ACS estimate vintage; observation date December 31 is a time-series convention, not a publication date.

## Scope and geographic acceptance

The reviewed L-ACS.2A.5 archive is required by SHA-256 and internal inventory. Candidate acquisition is limited to Census ACS5 B01003_001E and B19013_001E, 2011–2024, where the reviewed inventory establishes a same-code ZCTA candidate. The user-reported evidence is 104/139 identities in 2011–2020 and 109/139 in 2021–2024, with 103 across all 14 years and all 13 core ZIPs across those years. These counts must be independently verified from the local archive; they are not encoded as data. 2009–2010 are out of scope.

The basis is 2010 ZCTAs for ACS 2011–2020 and 2020 ZCTAs for 2021–2024. Summary level 860 is whole ZCTA; 2011–2019 API requests carry a state qualifier as request provenance. A returned state code is validated, and multiple requests for the same native observation must agree exactly. A missing/contradictory value or different estimate cannot be averaged, summed or silently deduplicated. API reference dates do not define geography basis.

A reviewer should approve same-code candidates only after reviewing the 2010–2020 relationship and 2020 county relationship output. A proposed reproducible exception policy is: flag any split or merge, missing same-code intersection, missing relationship evidence, or multi-state 2020 ZCTA; record both fractions of land retained and the involved identities. Report all material boundary changes and obtain an explicit reviewer decision rather than imposing an unapproved automatic cutoff. Land overlap is not population equivalence. Cross-state flags apply only to the 2020 county file, not 2010; historical state-part ambiguities require independent review. Exact Redfin polygons are not required if the reviewer accepts and records their absence and the proxy limitation. ZIPs with no approved mapping remain in the Redfin-only universe.

Official sources: [whole versus state-part summary levels](https://www2.census.gov/api-documentation/using-data-census-gov-differences-in-zcta_zip-code-summary-levels.pdf), [2019 ACS geography](https://api.census.gov/data/2019/acs/acs5/geography.html), [geographic variants](https://www.census.gov/programs-surveys/geography/guidance/geo-variants.html), [2021 ACS geography](https://www.census.gov/programs-surveys/acs/geography-acs/geography-boundaries-by-year.2021.html), and the [2010–2020 ZCTA](https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta510_zcta520_natl.txt) and [2020 ZCTA–county](https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_county20_natl.txt) relationship files.

## Single bounded local evidence operation

The independently reviewed archive exists only on the Mac. With the repository environment active, run once from its root. The operation downloads only the two specified official relationship text files into a new directory; it does not call the ACS API or acquire historical estimates. It verifies the evidence archive and every internal file hash, checks the 139-market manifest, builds same-code candidate requests, hashes both relationship files, and reports land overlap and all 2020 state intersections. Output is a new review artifact and is not an approval.

```sh
PYTHONPATH=. python scripts/prepare_local_acs5_acceptance.py \
  --evidence artifacts/lacs2a/evidence-final-2a5.zip \
  --download-directory artifacts/lacs2b/relationship-files \
  --output artifacts/lacs2b/acceptance-candidate.json
```

Default pipe-delimited Census fields are `GEOID_ZCTA5_10`, `GEOID_ZCTA5_20`, `AREALAND_PART`, `AREALAND_ZCTA5_10`, `AREALAND_ZCTA5_20`, and `GEOID_COUNTY_20`. If a provider schema differs, the command fails closed; inspect official headers and use the explicit column-name options shown by `--help`. Existing local files can instead be supplied with `--change-file` and `--county-file`. Review `missing_relationship_zctas`, `cross_state_2020`, splits/merges, land fractions and acquisition request identities. Counts and exception findings are pending that live local operation.

## Experimental contracts and remaining gate

`sources.census_acs.local_zcta` constructs vintage-bound native identities and a targeted ACS5-only plan using the existing ACS request planner. It verifies response identity and classifies existing Census missing-value sentinels; it can build physical artifacts with the existing source artifact writer, including native geographic vintage, ACS vintage, request states, original variable, nominal income dollar year and bound mapping/evidence digests. The batch builder requires explicit reviewed mapping rows and does not publish or advance pointers. It is a callable integration primitive, not an authorized workflow dispatch.

`regime.local_acs5_input.compose_verified_local_acs5` verifies the experimental artifact and approved mapping digest, reads R3 through L-B0's hash-checked read-only adapter, and composes the separate native supplement in memory. Population and income remain independently available Market Context inputs. Price-to-income is derived through existing mechanics when Local price and income are available. This contract does not add payment burden, national mortgage rates, parent-geography values, unsupported permits, feature weights, axis weights, calibration or a regime run. The existing feature builder's date and publication-time limitations still apply.

This draft does **not** install an approved mapping or execute acquisition. Local review must approve exact mappings and inspect the actual official relationships before any acquisition. The current primitives still require an operator to persist reviewed mapping rows and a governed acceptance decision; they do not themselves constitute an authorized end-to-end L-B1 run or point-in-time release reconstruction.

After geographic review and separate acquisition authorization, save the approved candidate mappings as a JSON list, retaining all candidate fields and adding `reviewer_disposition: approved`, a nonempty `reviewer`, and the `acceptance_identity` from the candidate acceptance file. After separate authorization, the manual `scripts/build_local_acs5_supplement.py` verifies the archive, acceptance and reviewed scope against the generated Local manifest, performs only the exact planned ACS5 requests, and writes physical artifacts inside `artifacts/local_acs5_experimental/`. See `--help`. It does not mutate the accepted R3 or publish. Do not invoke it as part of this gate.

## L-ACS.2B reviewed scope and batching

The independently reviewed local acceptance file must have SHA-256 `b1a8c1738d96431c9a37582ddb2d3a1eef0336305b1448196b3b59b79be9758f` and acceptance identity `6556b9bd5ea3fccae42365cfa60f7e636e4580f24c6ea055c9c1c3e3d2129d8c`. The review reports 1,476 candidate ZIP/vintage pairs covering 110 distinct native ZCTAs; 103 are matched in every vintage. Among those, 74 pass a provisional 90% land-overlap screen in both directions (including all 13 core markets), while 29 have materially changed boundaries. Six are newly matched in 2021, one is discontinued after 2020, and 29 never matched. The 2020 county relationship file found no cross-state intersection among 109 matched ZCTAs. These reported counts are independently verified user-provided facts, not reproduced in Cloud; the local preflight computes them from the exact acceptance file.

Ninety percent in each direction is a **screen**, not a measure of population equivalence or a claim that Redfin ZIP boundaries match Census ZCTAs. All 1,476 provider-verified candidate pairs remain eligible for reviewed acquisition regardless of continuity classification. A ZIP's growth, rolling change, smoothing, normalization or other longitudinal feature must never bridge a material or unverified 2010-to-2020 geography discontinuity; features must partition or reset at the boundary. Newly matched and discontinued cases do not have an assumed continuous history. This PR records the screening result and continuity requirement but does not change the shared scoring engine to enforce segmentation; therefore such scoring remains gated until a later implementation handles it. The Local input adapter does prevent a 2010-basis annual observation from being carried forward into 2021 or beyond, including a discontinued ZCTA. Native observations for both vintages remain separate; no geographic blending is permitted.

Generate the offline candidate review and unapproved acquisition plan from the exact local acceptance file:

```sh
PYTHONPATH=. python scripts/plan_local_acs5_acquisition.py \
  --acceptance artifacts/lacs2b/acceptance-candidate.json \
  --output artifacts/lacs2b/acquisition-preflight.json
```

The default `multi` plan groups explicit codes by ACS vintage and request state, with at most 200 codes per chunk. With both historical state groups present and no chunk overflow the theoretical minimum is 23 requests: 18 state-qualified groups for 2011–2019, plus five national groups for 2020–2024. The preflight reports actual groups, chunks and the maximum 2,952 observation cells (1,476 pairs × two variables); actual available cells depend on provider responses. It does not assert provider multi-code support. No ZIP mapping is approved by this command.

For an authorized bounded provider-syntax verification, make at most two representative requests (one historical state-qualified, one national):

```sh
PYTHONPATH=. python scripts/probe_local_acs5_batch.py \
  --preflight artifacts/lacs2b/acquisition-preflight.json \
  --receipt-dir artifacts/lacs2b/provider-probe
```

This probe requires `CENSUS_API_KEY` and returns a content-addressed proof only if both exact two-code requests succeed. It is not a full historical acquisition. If the provider rejects the syntax, generate a separate plan with `--mode single`; its printed request count reflects controlled individual-code fallback. A passing two-code probe does not prove larger chunks work: every response must pass strict identity and completeness checks. A failed chunk is left resumable rather than silently treated as no observations or automatically retried as a different request.

A future separately authorized execution requires a reviewed mapping JSON list with every candidate row explicitly marked `reviewer_disposition: approved`, a nonempty `reviewer`, and the verified `acceptance_identity`; the mapping list must cover exactly the preflight plan. Invoke `scripts/build_local_acs5_supplement.py --help` for its arguments, including the probe proof for multi mode. It writes immutable exact-request receipts and per-vintage physical artifacts inside the experimental root, and resumes completed requests only after receipt revalidation. Missing returned identities are recorded explicitly, not synthesized as HTTP 204. Conflicting state-qualified observations fail closed. The final inventory binds every receipt, native artifact, mapping and acceptance identity. No production catalog or accepted serving database is touched.

## Acquisition closeout and read-only composition acceptance

The independently reviewed Mac acquisition at head `88581883bd6aac0f5c0933ef69591eb91336b4db` reports 23 successful batches, 1,476 returned native observations per variable before omission handling, and 2,897 available physical facts: 1,476 population and 1,421 income. The 55 unavailable incomes comprise 54 provider sentinels and one provider null. All 364 expected core facts were available. This report is user-provided; Cloud cannot inspect the Mac-local archive or rerun that review.

Run this one read-only command against the exact accepted R3 and acquired artifacts. It verifies the supplied archive and mapping hashes and inventory identity; recomputes physical values and lineage from all 23 receipts; checks the 139 ZIPs, independent population/income observations, explicit omissions, core coverage, Local price-to-income components, zero-denominator handling and geography-basis carry-forward; and hashes all source files before and after. It prints the acceptance report without writing or scoring regimes.

```sh
PYTHONPATH=. python scripts/accept_local_acs5_composition.py \
  --db artifacts/accepted_serving/serving__market__2026-08__r3__ad3ee357861fa93e__ec64d03c751e1117/materialized/market_serving.duckdb \
  --root artifacts/local_acs5_experimental/lacs2c_august_r3_v1 \
  --mapping artifacts/lacs2b/approved-mappings-v1.json \
  --evidence artifacts/local_acs5_experimental/lacs2c_august_r3_v1.zip
```

`safe_local_percent_change` provides a Local data-contract primitive that preserves source zeroes but returns missing for a zero denominator; it is not wired into the shared scoring engine. Longitudinal feature segmentation at material or unverified geography changes remains a required implementation and validation gate before L-B1 scoring.
