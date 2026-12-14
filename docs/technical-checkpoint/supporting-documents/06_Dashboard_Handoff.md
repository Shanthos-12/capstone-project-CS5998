# Milestone 5: historical forecasting dashboard

Completed November 25, 2026 for the dashboard scope agreed in chat.

Implementation: same-origin packaged HTML/CSS/ES modules served at `/dashboard` by FastAPI. UTC date/hour controls derive their limits from model metadata; New York window labels show explicit EST/EDT. The SVG map uses local official polygons, joined by zone ID, with keyboard selection and a dropdown alternative. Top-K and all-zone tables rank the full prediction response using unrounded counts and ascending-ID ties. Display rounding is one decimal. Zero counts remain valid; missing predictions are never shown as zeros. Results clear on new time selection or request failure; stale responses cannot replace newer requests.

`/zone-boundaries` independently verifies local geometry against the frozen spatial source checksum, validates zone names and polygon geometry, dissolves multipart zones and caches the successful result. Boundary failures leave prediction readiness intact and the UI can still display rankings. No external map tiles, JavaScript libraries, fonts, downloads, installation, model training or parameter selection are involved.

Validation:
- 45 targeted Python tests passed: existing API and real-artifact parity suite plus seven new geometry/delivery tests.
- Five JavaScript synthetic contract tests passed with Node 20.18.0.
- Offline wheel packaging verified all four browser assets are present.
- Browser rendered 20 zones and March 19 noon UTC predictions: Midtown Center 157.8; top five IDs 236, 186, 237, 239, 162 match `/hotspots`.
- Browser verified changing top K and zone selection, keyboard map selection, clearing stale values after invalid first-day 00:00 input, and March 9 07:00 UTC displayed as 03:00 EDT.
- Desktop and mobile views inspected; mobile DOM width equals content width (no horizontal overflow). Screenshots and actual HTTP response evidence are in `artifacts/q1-2025/dashboard/`.
- Frozen model and freeze checksums match Milestone 4. Existing real-artifact parity tests passed; canonical metrics were not recomputed or modified.

Start with the README's existing `streamcast serve` command and visit `/dashboard`. The QA server was temporary. Changes are not committed or pushed as part of this implementation.

Limits: historical Q1 2025 replay over 20 training-selected zones, not a live feed. Input controls use UTC; displayed map colour scales adapt per hour. Pickups are a demand proxy; no unmet-demand or repositioning claims. Full original proposal items (longer period and additional analyses), Kafka and hosted deployment remain outside this milestone. A single existing Starlette/AnyIO deprecation warning appeared in Python tests. Local docs and generated evidence remain ignored under the repository's existing policy; README contains the tracked handoff.
