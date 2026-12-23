# Step 7D: separate-checkout and environment reproduction

Implemented and verified: 22 December 2026. **Step 7D is complete for the declared same-host, local-dependency-image mode.** This increment adds reproduction preflight, a separate local Git checkout, a separate virtual environment, annual data/forecast comparisons and an owned API/dashboard smoke test. See the [verified reproduction report](Step_7D_Reproduction_Results.md). The original model, assessment and earlier benchmark/recovery outputs remain preserved. Final handoff remains open.

## Reproduction scope

The runner uses existing verified local inputs and a **copy of the installed dependency files**. It does not download sources, resolve/install packages, fit/select models or recalculate assessment accuracy. It runs on the same host, OS and base Python interpreter. This is a separate checkout/environment test with recorded provenance; it is not an independent PyPI installation or a different-machine/OS certificate.

The new environment has its own prefix, interpreter entry points and regular-file copies of the installed packages. User-site imports and inherited Python path overrides are disabled. Only the copied project's editable path and `direct_url.json` are relocated. All other dependency-file hashes must match the source image. Native imports and Linux memory mappings are checked for original-environment library leakage. Shared standard-library/OS libraries remain part of the declared common platform.

## Commands

From `/home/shanthosh/Learning/streamcast`, run preflight alone with a new name:

```bash
.venv/bin/python -m streamcast.reproduction \
  --config configs/reproduction-step7d-v1.toml \
  --run-name my-step7d-preflight-v1 --preflight-only
```

Run the complete reproduction with another new name:

```bash
.venv/bin/python -m streamcast.reproduction \
  --config configs/reproduction-step7d-v1.toml \
  --run-name my-step7d-reproduction-v1
```

Existing names are refused. Failed attempts retain diagnostics instead of being overwritten. The API check binds an owned ephemeral `127.0.0.1` port and shuts it down afterward; it does not load or stop an existing dashboard server. No remote Git fetch, dependency installation or automatic data download occurs.

## Preflight and checkout

Preflight checks the original frozen model's schema, kernels, parameters, feature/cohort contract and dependency versions; the declared requirement-file pins; the completed Step 7C reference publications and every recorded reference input; available disk/RAM; and the installed dependency image. Missing or incompatible evidence blocks setup and produces a preflight failure record.

The Git checkout is cloned from the local repository with `--no-hardlinks`, detached at the recorded HEAD. A manifest records exact copies of the tracked working tree and explicitly listed new Step 7D files, including current uncommitted implementation changes. Tracked deletions are preserved. Local IDE files, raw datasets and environments are not included as code overlays. The original Git index and worktree are not changed by the runner; no commit or push is performed.

All raw files/manifests, original prepared context required by the frozen model, saved model/validation artifacts and saved final-assessment evidence are restored as independent regular-file copies. Checksums are verified and original inodes are not shared. Original prepared data provides the preserved model's validation context; the fresh workflow still rebuilds all twelve months from copied raw files into new private stage outputs. Its forecasts and the API smoke test use the newly rebuilt history after it matches the frozen history checksum.

The earlier Step 7C reference is read as immutable evidence. Its recorded input files must still match, including the original computation modules. Additional orchestration modules do not rewrite the historical record. The new checkout and new workflow receive their own code/input identities; they do not pretend to resume the old run under changed code.

## Absolute-path portability

The original freeze records absolute provenance paths, so a byte-for-byte copy cannot resolve inputs at a different checkout root. The reproduction retains an exact `original-freeze.json`, then creates a separate relocated freeze in the copied bundle. **Only the keys of `freeze.inputs` are mapped from the recorded project root to the checkout root.** Their size/checksum values and every other freeze field must remain identical. The original model weights, source configurations, splits, selection, features, parameters, metric values and artifact identities remain unchanged.

`relocation.json` records original/relocated freeze hashes, both roots and the copied-bundle inventory. Validation checks the complete mapping, every copied input and all other freeze sections. Changing a parameter, metric, selection, identity value or model payload refuses reproduction. This is explicit metadata relocation, not relaxation of the existing loader's integrity checks. The default forecasting kernels and serving loader are unchanged.

Saved final-assessment files retain their original freeze checksum. The reproduction-only serving adapter verifies them against the local original-freeze copy rather than editing metrics or test-access records. It serves already saved results and performs no new held-out scoring. The original test remains exposed.

## Execution and comparison

After checkout/environment/bundle checks pass in the new interpreter, the existing workflow runs all five stages in fresh private directories: source verification, preprocessing, annual chronological splits, temporal features and fixed-model sample forecasts. Every stage must complete on its first attempt; no old computational stages may be reused.

The host-side comparer verifies both published authorities and compares the generated Parquet outputs and explicit scientific fields, using the same duplicate/null/schema-aware equality policy as Step 7C. It also compares all selected-zone forecasts over the configured two-hour sample. Storage paths, timestamps, report hashes and stage timings can differ; data and forecast differences fail the run. This is functional reproduction, not a new performance benchmark or accuracy result.

The real loopback API smoke test uses the reproduced data and relocated frozen model. It checks health/readiness/model/cohort, dashboard HTML/script/geometry delivery, predictions, hotspot ordering, preceding history and access to the unchanged saved assessment. This is HTTP delivery/contract evidence; a new interactive browser walkthrough is outside this increment.

## Output layout

```text
artifacts/reproductions/<run-name>/
  preflight.json                 # Pins, source image, Git/snapshot, reference and resource checks
  checkout-snapshot.json         # HEAD plus exact working-tree overlay
  environment-image.json         # Copied packages and the two editable-metadata relocations
  relocation.json                # Original/relocated freeze mapping and bundle hashes
  provenance/original-freeze.json
  checkout/                      # Independent local Git checkout plus copied inputs/model context
    artifacts/workflows/step7d-reproduced/
  environment/                   # Separate venv; no shared site-packages
  probe/, workflow/, smoke/      # Jobs, logs and child reports
  comparison/report.json
  api-responses.json
  report.json, report.md
```

These generated directories remain ignored by Git. A compact reviewed Markdown result can be tracked in the technical-checkpoint package. Before/after inventories protect existing raw/prepared/model/results, prior benchmark/recovery/preservation artifacts and the original dependency image. Current computational source/configuration bytes must also remain unchanged during execution. Only the fresh reproduction namespace receives outputs. Owned child process groups are stopped on failure or timeout.

## Verification and remaining limits

The labelled synthetic suite is `tests/test_reproduction.py`. It checks metadata-only path relocation, refusal of semantic/model/input corruption, symlink/path escape and overwrite refusal, genuine independent local Git checkout with an exact working-tree overlay, a separate venv importing copied fixture dependencies, import-override removal, requirement-pin mismatches/conflicts, blocked/preflight-only behavior, reference-file verification and owned-child timeout cleanup. Fixture freezes/metrics are explicitly synthetic and provide no real model findings.

All **20 synthetic tests passed** on 22 December 2026 (3.49 seconds):

```bash
.venv/bin/python -m pytest -q tests/test_reproduction.py
```

Standalone preflight `step7d-2026-12-22-preflight-v1` passed without creating a checkout/environment. The full run `step7d-2026-12-22-v1` then recomputed preflight and completed every declared phase. It used local Git HEAD `3202cbadf233f0780dde536c05aac974a49ad17e` plus the exact recorded working-tree overlay, a separate venv and a copied dependency image. No additional packages were installed or downloaded.

| Check | Recorded result |
| --- | --- |
| Declared requirement/project pins | All 26 verified |
| Copied installed distributions | All 38 versions matched in the new environment |
| Dependency-image files | 6,314 files recorded; only the two declared editable metadata files relocated; bytecode caches excluded |
| Import isolation | Project and checked dependencies imported from the new checkout/environment; no original-environment native mappings detected |
| Frozen serving context | Selected model, saved assessment and all 20 local zone geometries verified in the copied environment |
| Fresh annual workflow | All five stages completed on attempt 1; no old stage reuse |
| Data comparison | All 45 generated Parquet outputs byte-identical to the preserved Step 7C reference |
| Forecast comparison | All 40 zone forecasts across two hours matched |
| Real HTTP smoke checks | All 12 returned HTTP 200, including 40 prediction comparisons, hotspot/history checks and unchanged saved-assessment delivery |
| Preservation | All 1,844 original source/model/result/artifact files unchanged; original dependency image and computational code/configuration unchanged |
| Q1 checkpoint | All 311 comparisons verified |

The API used newly rebuilt private history after verifying that it matched the frozen history. Its health/readiness/model/zones, dashboard HTML/script, geometry, prediction, hotspot, history and evaluation checks are recorded in `api-responses.json` and the child smoke report. The owned server shut down after the test.

The original freeze SHA-256 remains `65566f816723a966cc2911c7244f2013486e5e5b4e2d5524eb650986ff2b485f`. The checked path-relocated copy has SHA-256 `627ba894aef371bc5907594b2126dec20e4b418fe3054d044c1399af2176a1bc`. Those different metadata hashes are expected: the full-field equality check permits only the absolute input-key mapping, while keeping original weights and all metric/configuration values unchanged. The original saved assessment still verifies against its exact original-freeze copy.

The curated results file exactly copies the generated Markdown report. Full preflight/overlay/environment/bundle inventories, the separate checkout/environment, workflow, comparison and HTTP evidence remain in ignored `artifacts/reproductions/step7d-2026-12-22-v1/`.

A full independent package installation, another OS/interpreter/machine, fresh model training, full-year trip-event replay and a new browser walkthrough are not certified by this local dependency-image mode. Final architecture/run documentation, repository/artifact access and assessment handoff remain separate roadmap work.
