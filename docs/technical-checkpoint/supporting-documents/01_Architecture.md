# StreamCast architecture

Historical Q1 checkpoint architecture, retained below. For the annual system, shared-clock raw replay and recovery/reproduction workflow, use the [current final architecture diagrams](../../final-handoff/StreamCast_Final_Architecture.md).

As of November 25, the Q1 preparation/EDA/features pipeline, baselines, temporal/spatial LightGBM, validation selection and frozen final held-out evaluation have run on real data. The historical-replay FastAPI service is implemented and verified. The Milestone 5 local dashboard is implemented; Kafka was future scope at that checkpoint. The 23 December extension is now verified locally; see [current architecture](../../final-handoff/StreamCast_Final_Architecture.md) and [Kafka results](../Kafka_Experiment_Results.md).

```mermaid
flowchart TD
    A[Official TLC monthly Parquet and zone lookup]
    B[Repeatable downloads and provenance manifest — implemented]
    C[(Preserved raw files — implemented)]
    P[Schema, timestamp, null and zone inspection — implemented]
    D[Validation, rejection audit and coverage checks — implemented]
    E[(Hourly zone pickup counts — Q1 implemented)]
    F[Chronological boundaries and training-only 20-zone selection — Q1 implemented]
    G[Training-period EDA — implemented]
    H[Strictly historical features by zone — implemented]
    I[Previous-hour/day/week baselines — implemented]
    J[LightGBM and validation selection — implemented]
    K[Frozen final test and hotspot evaluation — implemented and verified]
    L[(Model, predictions, metrics and run metadata — implemented)]
    M[Configuration, package and preprocessing CLI — implemented]
    N[Official zone boundaries — acquired and validated]
    O[Adjacency and lagged neighbour features — implemented]
    S[FastAPI historical forecasts and top-five zones — implemented]
    T[Bounded history before H and shared target-free features — implemented]
    U[Startup model/schema/data validation and readiness — implemented]
    V[Interactive historical dashboard — implemented]
    N --> V
    S --> V
    A --> B --> C --> D --> E --> F
    C --> P
    F --> G
    F --> H
    H --> I
    H --> J
    I --> K
    J --> K --> L
    L --> U
    U --> S
    E --> T --> S
    N --> O
    E --> O --> H
    M -. settings .-> B
    M -. settings .-> F
    M -. settings .-> J
```

The diagram shows data flow, not permission to use test outcomes for training. Training, validation and test roles remain separate. Neighbour features are lagged before joining to the forecast hour. Serving loads the frozen selected model once; it never trains, downloads inputs or reads precomputed forecast-row features.

Each replay request uses a UTC forecast hour. A fresh DuckDB context reads only necessary zones in `[H−168h,H)` from the verified aggregated Parquet; the spatial model includes required neighbours outside requested outputs. Known target/calendar rows contain no target count. The temporal SQL kernel is shared with offline feature generation, while spatial joins and categorical matrix conversion reuse existing code. Booster prediction is serialized; all model parameters remain fixed.

Routes: `/health`, `/ready`, `/zones`, `/model`, `/predict`, `/hotspots`. Health survives unavailable artifacts; readiness and prediction fail clearly. Forecast results carry UTC interval boundaries, model ID, historical-replay mode, latest completed observation hour and fractional predictions. Hotspots rank the full supported cohort with ascending zone-ID ties. This retrospective service does not establish a live TLC feed.

Milestone 5 adds `/dashboard`, packaged `/dashboard-assets/*`, and `/zone-boundaries`. The browser requests predictions from the same origin, joins local polygons by zone ID, and ranks the full unrounded response with stable ID ties. UTC controls avoid ambiguous local input; labels use America/New_York with EST/EDT. Map loading failure leaves forecast tables available. The geometry adapter verifies the frozen spatial boundary checksum and never changes adjacency or forecasts.
