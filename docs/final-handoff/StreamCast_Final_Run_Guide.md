# StreamCast final run guide

22 December 2026 · annual experiment `year2025-ablation-v1`

## Contents

1. [Prerequisites and preserved assets](#1-prerequisites-and-preserved-assets)
2. [Start the existing application](#2-start-the-existing-application)
3. [Demonstrate the end-to-end replay](#3-demonstrate-the-end-to-end-replay)
4. [Restore the separate asset archive](#4-restore-the-separate-asset-archive)
5. [Dependencies and official data acquisition](#5-dependencies-and-official-data-acquisition)
6. [Repeat verification safely](#6-repeat-verification-safely)
7. [Troubleshooting](#7-troubleshooting)

## 1. Prerequisites and preserved assets

Use the repository root, not `data/raw`. The reference installation is `/home/shanthosh/Learning/streamcast`, Python 3.12.3, Linux x86-64 and a local `.venv`. The pipeline uses POSIX file locks. The recorded benchmark host has an Intel Core Ultra 7 155H, 22 logical CPUs and 33,077,321,728 bytes of RAM. These describe the measured host, not minimum hardware requirements. The workflow protocol requires at least 20 GiB free disk and 2 GiB available memory; archive restoration also retains a staging copy.

The model needs more than its weight file. Keep the configuration, source identity records, annual prepared context, zone geometry, validation freeze and saved assessment together. The [148-file asset manifest](evidence/annual-assets.manifest.json) records this bundle. Code, dependencies, raw/prepared data and model artifacts are separate concerns; Git carries code and curated evidence, while the large assets remain ignored.

| Purpose | Preserved location, relative to the project root |
| --- | --- |
| Official local sources and acquisition records | `data/raw/` |
| Annual hourly/split/feature data | `data/processed/year2025-v1/` |
| Coverage, exclusions, split and feature reports | `docs/reports/year2025-v1/` |
| Selected model, adjacency, validation freeze | `artifacts/year2025-ablation-v1/validation-ablation/` |
| Saved November–December assessment | `artifacts/year2025-ablation-v1/final-test/` |
| Full local handoff archive | `artifacts/handoff/step7e-2026-12-22-v2/streamcast-annual-assets.zip` |

## 2. Start the existing application

These commands use the existing verified installation and original artifacts:

```bash
cd /home/shanthosh/Learning/streamcast
.venv/bin/python -m pip check
.venv/bin/python -m streamcast serve \
  --config configs/year2025-ablation-v1.toml --port 8765
```

Keep that terminal running. In a second terminal, verify readiness:

```bash
cd /home/shanthosh/Learning/streamcast
curl --fail http://127.0.0.1:8765/ready
curl --fail http://127.0.0.1:8765/model
```

Open [the local dashboard](http://127.0.0.1:8765/dashboard). Show historical context, choose **2025-12-01 at 12:00 UTC** for an example forecast, inspect the map and ranking, then open the saved evaluation view. Requests for H use observations strictly before H. The year shown is the historical simulation period, not a restriction that turns this into months-ahead forecasting. Stop the owned server with Ctrl+C.

## 3. Demonstrate the end-to-end replay

Create a new run with zero target-hour events consumed. Use a new name if `final-demo-v1` already exists; do not overwrite the verified Step 6 run.

```bash
cd /home/shanthosh/Learning/streamcast
.venv/bin/python -m streamcast replay-trips \
  --config configs/year2025-ablation-v1.toml \
  --start 2025-12-01T12:00:00Z --end 2025-12-01T14:00:00Z \
  --run-name final-demo-v1 --batch-size 500 --prepare-only
.venv/bin/python -m streamcast serve \
  --config configs/year2025-ablation-v1.toml \
  --replay-run final-demo-v1 --port 8767
```

Open [the attached replay dashboard](http://127.0.0.1:8767/dashboard) and demonstrate this sequence:

1. Show the run identity and initial forecast hour. Explain that the forecast is saved before reading events from that target hour. Date/hour controls are locked to the server clock.
2. Show the forecast map and top-five zone ranking. Counts are predictions of observed pickups, not available taxis or unmet requests.
3. Click **Process next batch**. The cursor advances, but unfinished target-hour counts remain hidden. Forecast H stays fixed while H is being consumed.
4. Continue until an hour completes. Reconciliation checks selected-zone counts against the prepared data. One transaction publishes completed observations, the next forecast and the next simulation clock.
5. Stop the server with Ctrl+C, then repeat only the `serve --replay-run final-demo-v1` command. Show that the same progress and saved forecast return.
6. Finish the two-hour sample and inspect its report at `artifacts/year2025-ablation-v1/trip-replay/final-demo-v1/report.json`.

The earlier verified sample processed 5,409 events in 12 batches, with all 40 selected-zone/hour counts matching offline data. Those are recorded Step 6 results, not a new full-year replay claim. The [integrated acceptance record](../technical-checkpoint/Step_6_Replay_API_Dashboard.md) contains the original browser/API/restart evidence.

## 4. Restore the separate asset archive

The local archive is **1,161,612,785 bytes** (about 1.08 GiB), containing 148 assets. Its SHA-256 is:

```text
2be5fa0b346182740f9b51810d59d75c2572bb0583a68c8abd48f6cd40f8f9bf
```

No public archive URL has been supplied or verified. Obtain this exact archive through the eventual approved submission/share link. Do not put it in Git. The checksums provide integrity against the recorded manifest; they do not themselves establish an accessible distribution channel.

Clone the published `main` revision containing this handoff, set up its environment as below, and place the archive outside the checkout's asset paths. The following example assumes a Linux checkout at `/tmp/streamcast-review` and the archive at `/tmp/streamcast-annual-assets.zip`; adjust those two locations to the actual paths. The target checkout must not already contain any bundle assets. Code/configuration must match the bundle manifest exactly.

```bash
cd /tmp/streamcast-review
.venv/bin/python -m streamcast.submission verify \
  --bundle /tmp/streamcast-annual-assets.zip \
  --sha256 2be5fa0b346182740f9b51810d59d75c2572bb0583a68c8abd48f6cd40f8f9bf
.venv/bin/python -m streamcast.submission restore \
  --bundle /tmp/streamcast-annual-assets.zip \
  --sha256 2be5fa0b346182740f9b51810d59d75c2572bb0583a68c8abd48f6cd40f8f9bf \
  --project /tmp/streamcast-review \
  --record /tmp/streamcast-review/artifacts/handoff/restored-v1
.venv/bin/python -m streamcast.submission serve-restored \
  --config configs/year2025-ablation-v1.toml \
  --relocation artifacts/handoff/restored-v1/relocation.json --port 8765
```

Restoration verifies the archive and every payload before publishing assets, refuses unsafe paths/symlinks/overwrites, and retains staging and an exact original-freeze copy. Only absolute frozen-input keys are mapped to the new checkout; weights, configuration, selection and saved assessment remain unchanged. Use `serve-restored` so saved metrics are verified against their original freeze. Ordinary serving against the relocated metadata does not provide that original assessment adapter.

For attached replay in a restored checkout, first run `replay-trips --prepare-only` as in section 3 with a fresh name. Then use the existing API loader injection:

```bash
.venv/bin/python - <<'PY'
from functools import partial
from pathlib import Path
import uvicorn
from streamcast.api import create_app
from streamcast.reproduction import load_reproduction_predictor
loader = partial(load_reproduction_predictor,
                 descriptor_path=Path('artifacts/handoff/restored-v1/relocation.json').resolve())
app = create_app(Path('configs/year2025-ablation-v1.toml').resolve(),
                 loader=loader, replay_run='final-demo-v1')
uvicorn.run(app, host='127.0.0.1', port=8767)
PY
```

The Step 7E restoration check used another local directory and the existing installed dependencies. Step 7D separately verified another local Git checkout/venv with copied packages. Neither result certifies installation on an independent machine or OS.

To prepare another archive from the original intact workspace, use a fresh output name:

```bash
.venv/bin/python -m streamcast.submission bundle \
  --output artifacts/handoff/my-new-release/streamcast-annual-assets.zip
```

A newly generated archive has its own checksum and manifest. Do not substitute it under the recorded release identity.

## 5. Dependencies and official data acquisition

The following are **user-run setup commands**, not steps performed automatically by preprocessing or by this handoff. Dependency source: the [Python Package Index](https://pypi.org/), using the repository's pinned requirements. Destination: the new checkout's `.venv`. Repository source: the public [main branch](https://github.com/Shanthos-12/capstone-project-CS5998/tree/main).

```bash
git clone --branch main https://github.com/Shanthos-12/capstone-project-CS5998.git /tmp/streamcast-review
cd /tmp/streamcast-review
python3.12 -m venv .venv
.venv/bin/python -m pip install \
  --constraint docs/final-handoff/evidence/reference-requirements.txt \
  -r requirements-dev.txt -r requirements-eda.txt -r requirements-models.txt -r requirements-api.txt
.venv/bin/python -m pip install --no-build-isolation --no-deps -e '.[dev,eda,models,api]'
.venv/bin/python -m pip check
```

A fresh package installation was not performed during Steps 7D/7E. The constraint file records the 37 installed third-party distributions, including transitive dependencies; the project itself is installed from the checkout. Missing platform libraries or unavailable pins are genuine setup failures to record, not reasons to silently substitute versions for the preserved experiment.

If the raw inputs are unavailable, official sources are the [NYC TLC trip-record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), its monthly CloudFront Parquet/lookup URLs recorded in `configs/year2025-v1.toml`, and the [NYC Open Data zone geometry endpoint](https://data.cityofnewyork.us/api/v3/views/8meu-9t5y/query.geojson?accessType=DOWNLOAD). Destination: the new checkout's `data/raw/`. Existing verified local files are preferred.

```bash
cd /tmp/streamcast-review
.venv/bin/python -m streamcast download --config configs/year2025-v1.toml
if curl --fail --location \
  'https://data.cityofnewyork.us/api/v3/views/8meu-9t5y/query.geojson?accessType=DOWNLOAD' \
  --output data/raw/taxi_zones.geojson; then
  date -u +%Y-%m-%dT%H:%M:%SZ > data/raw/taxi_zones.geojson.acquired-at.txt
fi
.venv/bin/python -m streamcast coverage --config configs/year2025-v1.toml
```

Run the geometry download only when that file is missing; preserve any existing source and provenance. Record geometry download failures before recording a completion time. A new download may have different bytes/acquisition metadata; it cannot silently replace a frozen input. Official raw data alone does not restore the saved model/metrics. Exact assessment reproduction uses the archived identities; a changed-source experiment needs a new identifier and protocol.

## 6. Repeat verification safely

These checks do not fit or rescore a model:

```bash
.venv/bin/python -m pytest -q tests/test_submission.py tests/test_reproduction.py
.venv/bin/python -m streamcast verify-checkpoint \
  --snapshot artifacts/checkpoint-preservation/2026-12-02-before-year2025-v1
.venv/bin/python -m streamcast.workflow \
  --config configs/workflow-step7c-v1.toml --run-name my-final-workflow-v1
```

The checkpoint command requires the original local preservation snapshot, which is not in the annual asset bundle. A new workflow rebuilds sources → preprocessing → splits → temporal features → frozen sample forecasts under ignored `artifacts/workflows/`. It uses a new run identity; do not treat the old workflow as resumable after changing its code/input contract. For interruption and separate-environment acceptance commands, use [Step 7C](../technical-checkpoint/Step_7C_Workflow_Recovery.md) and [Step 7D](../technical-checkpoint/Step_7D_Reproduction.md). Step 7D also requires its recorded Step 7C reference and original dependency image; it is not a bare-clone command.

Do not rerun training or final evaluation against original output names for a demonstration. The [evidence index](StreamCast_Evidence_Index.md) identifies the existing comparisons. The test period is already exposed.

## 7. Troubleshooting

| Symptom | Check/action |
| --- | --- |
| `.venv/bin/python: No such file` | Return to the repository root; confirm whether this is an installed checkout. |
| Browser cannot connect | Keep the serving terminal running; use its actual port; check `/ready`. `127.0.0.1` refers to the browser's own machine. |
| Port in use | Choose another unused port; stop only the server you own. |
| Health works but readiness fails | Inspect the serving terminal for missing/incompatible data, weights, versions or metadata. Health alone does not verify model readiness. |
| Frozen input/code checksum mismatch | Restore the compatible bundle/code; preserve the mismatch for diagnosis. Do not edit checksums to bypass validation. |
| Saved evaluation fails after relocation | Use the recorded relocation descriptor with `serve-restored`. |
| November forecast unavailable | Both ambiguous autumn hours are unknown, with the following history warm-up excluded. Try the documented December sample. |
| Existing run name refused | Use a fresh name; retain the old run for evidence. Resume only an unchanged run contract. |
| Missing data or failed coverage | Supply verified local sources first. Missing source coverage must not become zero demand. |
