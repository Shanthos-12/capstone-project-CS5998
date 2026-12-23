"""Typed FastAPI adapter for the reusable historical-replay predictor."""

from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import logging
import os
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.exceptions import HTTPException

from streamcast.prediction import PredictionError
from streamcast.annual_prediction import load_dashboard_predictor


class StrictSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ForecastTime(StrictSchema):
    forecast_hour: datetime

    @field_validator("forecast_hour", mode="before")
    @classmethod
    def explicit_utc(cls, value):
        if not isinstance(value,str) or "T" not in value or not value.endswith(("Z","+00:00")):
            raise ValueError("Provide an ISO-8601 UTC timestamp ending in Z or +00:00.")
        return value

    @field_validator("forecast_hour")
    @classmethod
    def whole_hour(cls, value):
        if value.tzinfo is None or value.utcoffset()!=timedelta(0) or value.minute or value.second or value.microsecond:
            raise ValueError("Forecast timestamps must be UTC and exactly hour-aligned.")
        return value


ZoneId = Annotated[int, Field(strict=True,gt=0)]


class PredictRequest(ForecastTime):
    zone_ids: list[ZoneId] | None = None

    @field_validator("zone_ids")
    @classmethod
    def distinct_zones(cls, value):
        if value is not None and (not value or len(value)!=len(set(value))):
            raise ValueError("Zone selections must be nonempty and contain distinct IDs.")
        return value


class HotspotsRequest(ForecastTime):
    k: Annotated[int,Field(strict=True,ge=1)] = 5


class ErrorDetail(StrictSchema):
    code: str
    message: str
    details: dict = Field(default_factory=dict)


class ErrorResponse(StrictSchema):
    error: ErrorDetail


class HealthResponse(StrictSchema):
    status: Literal["ok"]


class ReadyResponse(StrictSchema):
    ready: bool
    error: ErrorDetail | None = None


class Zone(StrictSchema):
    zone_id: int
    zone_name: str


class ZonesResponse(StrictSchema):
    zones: list[Zone]


class ZoneForecast(Zone):
    predicted_pickups: Annotated[float,Field(ge=0,allow_inf_nan=False)]


class RankedForecast(ZoneForecast):
    rank: int


class ForecastEnvelope(StrictSchema):
    forecast_start: datetime
    forecast_end: datetime
    timezone: Literal["UTC"]
    model_id: str
    mode: Literal["historical_replay"]
    latest_observation_hour_used: datetime
    replay_run_id: str | None = None
    simulation_clock: datetime | None = None
    replay_revision: int | None = None


class PredictResponse(ForecastEnvelope):
    predictions: list[ZoneForecast]


class HotspotsResponse(ForecastEnvelope):
    k: int
    zone_universe_size: int
    hotspots: list[RankedForecast]


class ModelResponse(StrictSchema):
    model_id: str
    feature_schema_version: str
    features: list[str]
    training_start: datetime
    training_end: datetime
    forecast_horizon_hours: Literal[1]
    mode: Literal["historical_replay"]
    timezone: Literal["UTC"]
    calendar_timezone: Literal["America/New_York"]
    source_start: datetime
    available_forecast_start: datetime
    available_forecast_end_exclusive: datetime
    supported_zone_count: int
    prediction_policy: str
    unavailable_forecast_intervals: list[dict] = Field(default_factory=list)
    history_end_exclusive: datetime | None = None
    experiment_id: str | None = None
    replay: dict | None = None
    annual_exploration: dict | None = None


class HistoryRequest(ForecastTime):
    zone_id: ZoneId
    hours: Annotated[int, Field(strict=True,ge=1,le=744)] = 72


class EvaluationSeriesRequest(HistoryRequest):
    hours: Annotated[int, Field(strict=True,ge=1,le=168)] = 72


class ReplaySnapshotRequest(StrictSchema):
    zone_id: ZoneId | None = None
    hours: Annotated[int,Field(strict=True,ge=1,le=744)] = 72
    k: Annotated[int,Field(strict=True,ge=1)] | None = None


class ReplayAdvanceRequest(StrictSchema):
    expected_revision: Annotated[int,Field(strict=True,ge=0)]
    max_batches: Annotated[int,Field(strict=True,ge=1,le=10)] = 1


ERRORS = {status:{"model":ErrorResponse} for status in [409,422,503]}


def create_app(config_path=None, *, loader=load_dashboard_predictor,replay_run=None,replay_loader=None):
    path = Path(config_path or os.environ.get("STREAMCAST_CONFIG","configs/year2025-ablation-v1.toml"))

    @asynccontextmanager
    async def lifespan(app):
        app.state.predictor = None
        app.state.startup_error = None
        app.state.replay = None
        try:
            app.state.predictor = loader(path)
            if replay_run is not None:
                from streamcast.replay_service import load_replay_service
                app.state.replay = (replay_loader or load_replay_service)(path,replay_run,app.state.predictor)
        except PredictionError as exc:
            app.state.startup_error = exc
        except Exception:
            logging.getLogger(__name__).exception("Unexpected service initialization failure")
            app.state.startup_error = PredictionError("initialization_failed","Prediction initialization failed; inspect the server logs.")
        if app.state.startup_error is not None:app.state.predictor=None
        yield
        app.state.predictor = None
        app.state.replay = None

    app = FastAPI(title="StreamCast historical replay",version="1.0.0",lifespan=lifespan)
    app.state.predictor = None
    app.state.replay = None
    app.state.startup_error = PredictionError("not_ready","Application startup has not completed.")
    dashboard_files = Path(__file__).with_name("dashboard")
    app.mount("/dashboard-assets", StaticFiles(directory=dashboard_files), name="dashboard-assets")
    boundary_cache = None

    @app.get("/dashboard", include_in_schema=False)
    def dashboard():
        return FileResponse(dashboard_files / "index.html")

    @app.get("/zone-boundaries", responses=ERRORS)
    def zone_boundaries():
        from streamcast.dashboard import load_boundaries
        from streamcast.prediction import signature
        nonlocal boundary_cache
        predictor = current()
        if boundary_cache is None:
            boundary_cache = load_boundaries(path, predictor)
        document, source, identity = boundary_cache
        try:
            if signature(source) != identity:
                raise OSError("Boundary source changed")
        except OSError as exc:
            raise PredictionError("boundaries_unavailable", "Local boundaries changed or were removed; restart the service after restoring them.") from exc
        return document

    def current():
        predictor = app.state.predictor
        if predictor is None:
            raise app.state.startup_error or PredictionError("not_ready","Prediction is not ready.")
        predictor.ready()
        if app.state.replay is not None:app.state.replay.ready()
        return predictor

    def replay_current():
        current()
        if app.state.replay is None:
            raise PredictionError('replay_not_attached','Start the service with --replay-run to use trip event replay.',409)
        return app.state.replay

    @app.exception_handler(PredictionError)
    async def prediction_error(request: Request, exc: PredictionError):
        return JSONResponse(status_code=exc.status,content={"error":{"code":exc.code,"message":exc.message,"details":exc.details}})

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        issues = [{"field":".".join(map(str,e["loc"])),"message":e["msg"],"type":e["type"]} for e in exc.errors()]
        return JSONResponse(status_code=422,content={"error":{"code":"invalid_request","message":"Request validation failed.","details":{"issues":issues}}})

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, exc: HTTPException):
        return JSONResponse(status_code=exc.status_code,content={"error":{"code":"http_error","message":str(exc.detail),"details":{}}})

    @app.get("/health",response_model=HealthResponse)
    def health():
        return {"status":"ok"}

    @app.get("/ready",response_model=ReadyResponse,response_model_exclude_none=True,responses={503:{"model":ReadyResponse}})
    def ready():
        try:
            current()
        except PredictionError as exc:
            return JSONResponse(status_code=503,content={"ready":False,"error":{"code":exc.code,"message":exc.message,"details":exc.details}})
        return {"ready":True}

    @app.get("/zones",response_model=ZonesResponse,responses=ERRORS)
    def zones():
        predictor = current()
        return {"zones":[{"zone_id":z,"zone_name":predictor.history.zone_names[z]} for z in predictor.zones]}

    @app.get("/model",response_model=ModelResponse,responses=ERRORS)
    def model():
        meta=current().metadata()
        if meta['feature_schema_version'] == 'annual-forecast-v1':
            meta['annual_exploration'] = {k: meta[k] for k in ['source_start', 'available_forecast_start', 'history_end_exclusive']}
        if app.state.replay is not None:
            state=app.state.replay.snapshot()
            meta.update(available_forecast_start=state['start'],available_forecast_end_exclusive=state['end'],
                        history_end_exclusive=state['clock'],replay={k:state[k] for k in ['run_id','clock','status','start','end']})
        return meta

    @app.post("/predict",response_model=PredictResponse,response_model_exclude_none=True,responses=ERRORS)
    def predict(request: PredictRequest):
        predictor=current()
        return (app.state.replay or predictor).predict(request.forecast_hour,request.zone_ids)

    @app.post("/hotspots",response_model=HotspotsResponse,response_model_exclude_none=True,responses=ERRORS)
    def hotspots(request: HotspotsRequest):
        predictor=current()
        return (app.state.replay or predictor).hotspots(request.forecast_hour,request.k)

    @app.post("/history", responses=ERRORS)
    def history(request: HistoryRequest):
        predictor = current()
        if app.state.replay is not None:
            return app.state.replay.historical(request.forecast_hour,request.zone_id,request.hours)
        if not hasattr(predictor, 'historical'):
            raise PredictionError('history_view_unavailable','This view requires the annual serving bundle.',409)
        return predictor.historical(request.forecast_hour,request.zone_id,request.hours)

    @app.post("/annual/history", responses=ERRORS)
    def annual_history(request: HistoryRequest):
        predictor = current()
        if not hasattr(predictor, 'historical'):
            raise PredictionError('history_view_unavailable','This view requires the annual serving bundle.',409)
        return predictor.historical(request.forecast_hour,request.zone_id,request.hours)

    @app.get("/evaluation", responses=ERRORS)
    def evaluation():
        predictor = current()
        if not hasattr(predictor, 'evaluation'):
            raise PredictionError('evaluation_unavailable','Saved annual evaluation is unavailable for this bundle.',409)
        return predictor.evaluation.summary()

    @app.post("/evaluation/series", responses=ERRORS)
    def evaluation_series(request: EvaluationSeriesRequest):
        predictor = current()
        if not hasattr(predictor, 'evaluation'):
            raise PredictionError('evaluation_unavailable','Saved annual evaluation is unavailable for this bundle.',409)
        return predictor.evaluation.series(request.forecast_hour,request.zone_id,request.hours,predictor.zones)

    @app.get('/replay',responses=ERRORS)
    def replay_state():
        return replay_current().snapshot()

    @app.post('/replay/snapshot',responses=ERRORS)
    def replay_snapshot(request: ReplaySnapshotRequest):
        return replay_current().snapshot(request.zone_id,request.hours,request.k)

    @app.post('/replay/advance',responses=ERRORS)
    def replay_advance(request: ReplayAdvanceRequest):
        return replay_current().advance(request.expected_revision,request.max_batches)

    return app


app = create_app()
