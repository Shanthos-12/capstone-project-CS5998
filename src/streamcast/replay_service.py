"""Serve a single verified trip replay run; SQLite is the simulation-clock authority."""

from contextlib import contextmanager
from datetime import timedelta
import json
import logging
from pathlib import Path
import re
import sqlite3

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.prediction import PredictionError, utc, validate_hour
from streamcast.trip_replay import TripReplay


class ReplayService:
    def __init__(self,runner):
        self.runner=runner
        self.run_id=runner.directory.name
        self.path=runner.directory/'state.sqlite3'
        if not self.path.is_file() or self.path.is_symlink():
            raise ValueError('Prepare the replay run before serving it')
        stat=self.path.stat();self.file_id=(stat.st_dev,stat.st_ino)
        self.ready()

    @contextmanager
    def read(self):
        """One read transaction prevents mixed clocks during an external CLI commit."""
        db=None
        try:
            self.runner.check_inputs();self.runner.predictor.ready()
            stat=self.path.stat()
            if (stat.st_dev,stat.st_ino)!=self.file_id or self.path.is_symlink():
                raise ValueError('Replay database was replaced')
            db=sqlite3.connect(self.path.as_uri()+'?mode=ro',uri=True,isolation_level=None,timeout=2)
            db.execute('PRAGMA query_only=ON');db.execute('BEGIN')
            rows=db.execute('SELECT identity FROM metadata').fetchall()
            if len(rows)!=1 or json.loads(rows[0][0])!=self.runner.identity:
                raise ValueError('Replay identity differs from the verified run')
            self.runner._validate_state(db)
            yield db
            self.runner.check_inputs()
        except (OSError,ValueError,sqlite3.Error) as exc:
            logging.getLogger(__name__).exception('Replay checkpoint unavailable')
            raise PredictionError('replay_unavailable','Replay inputs or checkpoint are unavailable or incompatible; restore the run before continuing.') from exc
        finally:
            if db is not None:db.close()

    def ready(self):
        with self.read() as db:
            clock=utc(db.execute('SELECT clock FROM progress').fetchone()[0])
            self._forecast(db,clock)

    def _forecast(self,db,clock):
        target=min(clock,self.runner.end-timedelta(hours=1))
        saved=db.execute('SELECT response FROM forecasts WHERE hour=?',[target.isoformat()]).fetchone()
        if not saved:
            raise PredictionError('replay_not_prepared','Replay has no saved forecast at its clock. Prepare or resume the run first.',409)
        response=json.loads(saved[0])
        if (utc(response['forecast_start'])!=target or utc(response['latest_observation_hour_used'])!=target-timedelta(hours=1)
            or response['model_id']!=self.runner.predictor.bundle.model_id):
            raise ValueError('Saved forecast does not match the replay clock/model')
        return {**response,'replay_run_id':self.run_id,'simulation_clock':clock.isoformat(),
                'replay_revision':self.runner.revision(db)}

    def predict(self,hour,zone_ids=None):
        hour=validate_hour(hour)
        with self.read() as db:
            clock=utc(db.execute('SELECT clock FROM progress').fetchone()[0]);result=self._forecast(db,clock)
            if hour!=utc(result['forecast_start']):
                raise PredictionError('replay_clock_mismatch','Use the forecast at the committed replay clock; arbitrary hours are disabled for this run.',409)
            if zone_ids is not None:
                self._zones(zone_ids)
                by_id={p['zone_id']:p for p in result['predictions']}
                result['predictions']=[by_id[z] for z in zone_ids]
            return result

    def _zones(self,zones):
        if not zones or len(zones)!=len(set(zones)) or any(type(z) is not int or z not in self.runner.zones for z in zones):
            raise PredictionError('invalid_zones','Select distinct supported zone IDs.',422)

    def hotspots(self,hour,k=5):
        if type(k) is not int or not 1<=k<=len(self.runner.zones):
            raise PredictionError('invalid_k','Select a hotspot count within the modelled zone set.',422)
        result=self.predict(hour)
        ranked=sorted(result.pop('predictions'),key=lambda p:(-p['predicted_pickups'],p['zone_id']))[:k]
        return {**result,'k':k,'zone_universe_size':len(self.runner.zones),
                'hotspots':[dict(p,rank=i+1) for i,p in enumerate(ranked)]}

    def _history(self,db,cutoff,zone,hours):
        self._zones([zone]);cutoff=validate_hour(cutoff)
        clock=utc(db.execute('SELECT clock FROM progress').fetchone()[0])
        if type(hours) is not int or not 1<=hours<=744:
            raise PredictionError('invalid_history_request','Use 1–744 preceding hours.',422)
        if not self.runner.bootstrap.start<cutoff<=clock:
            raise PredictionError('replay_clock_mismatch','History can include only observations before the committed replay clock.',409)
        first=max(self.runner.bootstrap.start,cutoff-timedelta(hours=hours));end=min(cutoff,self.runner.start)
        values={}
        if first<end:
            with duckdb.connect() as con:
                con.execute('SET threads=2')
                rows=con.read_parquet(str(self.runner.bootstrap.path)).filter(
                    f"zone_id={zone} AND pickup_hour_utc>=TIMESTAMP '{first.replace(tzinfo=None)}' AND pickup_hour_utc<TIMESTAMP '{end.replace(tzinfo=None)}'"
                ).project('pickup_hour_utc,pickup_count,coverage_status').fetchall()
            values={utc(h.isoformat()+'Z'):(n,status,'bootstrap') for h,n,status in rows}
        for h,n in db.execute('SELECT hour,pickup_count FROM published WHERE zone_id=? AND hour>=? AND hour<? ORDER BY hour',
                              [zone,first.isoformat(),cutoff.isoformat()]):
            values[utc(h)]=(n,'covered','trip_replay')
        points=[];hour=first
        while hour<cutoff:
            count,status,source=values.get(hour,(None,'unavailable','unavailable'))
            points.append({'hour':hour.isoformat(),'observed_pickups':count,'coverage_status':status,'source':source})
            hour+=timedelta(hours=1)
        return {'zone_id':zone,'as_of':cutoff.isoformat(),'timezone':'UTC','replay_run_id':self.run_id,
                'simulation_clock':clock.isoformat(),'points':points}

    def historical(self,hour,zone,hours=72):
        with self.read() as db:return self._history(db,hour,zone,hours)

    def snapshot(self,zone_id=None,hours=72,k=None):
        zone=self.runner.zones[0] if zone_id is None else zone_id
        self._zones([zone]);k=min(5,len(self.runner.zones)) if k is None else k
        if type(k) is not int or not 1<=k<=len(self.runner.zones):
            raise PredictionError('invalid_k','Select a hotspot count within the modelled zone set.',422)
        with self.read() as db:
            clock,_,_,status=db.execute('SELECT clock,cursor_time,cursor_row,status FROM progress').fetchone();clock=utc(clock)
            forecast=self._forecast(db,clock)
            history=self._history(db,utc(forecast['forecast_start']),zone,hours)
            completed=db.execute('SELECT hour,event_count,counts,offline_counts FROM completed ORDER BY hour DESC').fetchall()
            last=None
            if completed:
                h,total,counts,expected=completed[0]
                response=json.loads(db.execute('SELECT response FROM forecasts WHERE hour=?',[h]).fetchone()[0])
                last={'hour':h,'zone_id':zone,'observed_pickups':json.loads(counts)[str(zone)],
                      'predicted_pickups':next(p['predicted_pickups'] for p in response['predictions'] if p['zone_id']==zone),
                      'event_count':total,'counts_match':json.loads(counts)==json.loads(expected)}
            ranked=sorted(forecast['predictions'],key=lambda p:(-p['predicted_pickups'],p['zone_id']))[:k]
            return {'run_id':self.run_id,'revision':self.runner.revision(db),'clock':clock.isoformat(),
                    'start':self.runner.start.isoformat(),'end':self.runner.end.isoformat(),'status':status,
                    'batch_size':self.runner.batch_size,'events_committed':db.execute('SELECT COALESCE(SUM(events),0) FROM batches').fetchone()[0],
                    'batches_committed':db.execute('SELECT COUNT(*) FROM batches').fetchone()[0],
                    'pending_events':db.execute('SELECT SUM(pickup_count) FROM pending').fetchone()[0],
                    'hours_completed':len(completed),'forecast':forecast,'history':history,'last_completed':last,
                    'completed_hours':[{'hour':h,'event_count':n,'counts_match':json.loads(c)==json.loads(e)} for h,n,c,e in reversed(completed)],
                    'hotspots':[dict(p,rank=i+1) for i,p in enumerate(ranked)]}

    def advance(self,expected_revision,max_batches=1):
        if type(expected_revision) is not int or expected_revision<0 or type(max_batches) is not int or not 1<=max_batches<=10:
            raise PredictionError('invalid_replay_request','Use a nonnegative revision and 1–10 batches.',422)
        try:
            self.runner.run(max_batches,expected_revision=expected_revision,stop_after_hour=True)
        except PredictionError:raise
        except ValueError as exc:
            if 'Another process' in str(exc):
                raise PredictionError('replay_busy','A replay writer is active. Refresh after it finishes.',409) from exc
            logging.getLogger(__name__).exception('Replay processing failed')
            raise PredictionError('replay_processing_failed','Replay stopped before publication. Committed progress is retained; inspect the local runner logs.') from exc
        except (OSError,sqlite3.Error,duckdb.Error) as exc:
            logging.getLogger(__name__).exception('Replay processing failed')
            raise PredictionError('replay_processing_failed','Replay processing stopped. Committed progress is retained; inspect the local runner logs.') from exc
        return self.snapshot()


def load_replay_service(config_path,run_name,predictor):
    if not re.fullmatch(r'[A-Za-z0-9_-]+',run_name):raise ValueError('Invalid replay run name')
    config_path=Path(config_path).resolve();config=load_config(config_path)
    directory=storage_path(config_path,config,'artifacts')/'trip-replay'/run_name
    path=directory/'state.sqlite3'
    if directory.is_symlink() or path.is_symlink() or not path.is_file():
        raise ValueError('Prepare the replay run with replay-trips --prepare-only first')
    with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as db:
        identity=json.loads(db.execute('SELECT identity FROM metadata').fetchone()[0])
    runner=TripReplay(config_path,identity['start'],identity['end'],run_name,identity['batch_size'],predictor=predictor)
    return ReplayService(runner)
