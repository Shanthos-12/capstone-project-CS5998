"""Local chronological trip replay with transactional progress and reconciled publications.

Only raw pickups in the frozen selected geographic zones and covered unambiguous
local hours are replayed. This is historical simulation, never a live source.
"""

from collections import Counter
from contextlib import contextmanager
from datetime import timedelta, timezone
import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import platform
import re
import sqlite3

import duckdb

from streamcast.annual_prediction import AnnualPredictor, load_dashboard_predictor
from streamcast.config import load_config, storage_path
from streamcast.features import add_temporal_values
from streamcast.forecast_candidates import add_candidate_features
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.prediction import PredictionError, signature, utc, validate_hour, _verified
from streamcast.preprocessing import verify_local_source, month_hours
from streamcast.spatial import add_spatial_view


@contextmanager
def transaction(db):
    db.execute('BEGIN IMMEDIATE')
    try:
        yield
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise


def _strict_hour(value):
    try:return validate_hour(utc(value))
    except PredictionError as exc:raise ValueError(str(exc)) from exc


def _identity(paths):
    return {str(p.resolve()):{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in sorted(paths)}


class ReplayHistory:
    """Forecast history = pre-replay bootstrap + committed replay publications only."""
    def __init__(self, bootstrap, db, start):
        self.bootstrap,self.db,self.replay_start=bootstrap,db,start
        self.start,self.end=bootstrap.start,bootstrap.end
        self.zone_names,self.timezone=bootstrap.zone_names,bootstrap.timezone

    def check_file(self):self.bootstrap.check_file()

    def features_at(self,hour,zones,lags,windows,adjacency=None):
        hour=validate_hour(hour)
        clock=utc(self.db.execute('SELECT clock FROM progress').fetchone()[0])
        if hour!=clock:raise PredictionError('replay_clock_mismatch','Only the current committed replay clock may be forecast.',409)
        required=set(zones)
        if adjacency:required.update(n for z in zones for n in adjacency['neighbours'][str(z)])
        lookback=max(lags+windows);first=hour-timedelta(hours=lookback)
        end=min(hour,self.replay_start)
        self.check_file()
        with duckdb.connect() as con:
            con.execute('SET threads=2')
            con.read_parquet(str(self.bootstrap.path)).filter(
                f"pickup_hour_utc>=TIMESTAMP '{first.replace(tzinfo=None).isoformat()}' AND pickup_hour_utc<TIMESTAMP '{end.replace(tzinfo=None).isoformat()}' AND zone_id IN ({','.join(map(str,sorted(required)))})"
            ).project('zone_id,pickup_hour_utc,pickup_count').create_view('bootstrap')
            con.execute('CREATE TABLE replayed(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_count BIGINT)')
            published=self.db.execute('SELECT zone_id,hour,pickup_count FROM published WHERE hour>=? AND hour<? ORDER BY hour,zone_id',
                                      [first.isoformat(),hour.isoformat()]).fetchall()
            if published:con.executemany('INSERT INTO replayed VALUES (?,?,?)',[(z,utc(h).replace(tzinfo=None),count) for z,h,count in published if z in required])
            con.sql('SELECT * FROM bootstrap UNION ALL SELECT * FROM replayed').create_view('observations')
            n=con.sql('SELECT COUNT(pickup_count) FROM observations').fetchall()[0][0]
            duplicates=con.sql('SELECT COUNT(*) FROM (SELECT zone_id,pickup_hour_utc FROM observations GROUP BY 1,2 HAVING COUNT(*)<>1)').fetchall()[0][0]
            if duplicates or n!=lookback*len(required):
                raise PredictionError('insufficient_history','Replay requires a complete committed preceding history window.',409)
            con.execute('CREATE TABLE targets(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP)')
            con.executemany('INSERT INTO targets VALUES (?,?,?)',[(z,hour.replace(tzinfo=None),hour.astimezone(self.timezone).replace(tzinfo=None)) for z in zones])
            add_temporal_values(con,lags,windows,targets='targets')
            con.sql('SELECT * FROM feature_values').create_view('temporal')
            if adjacency:
                add_spatial_view(con,adjacency);view='spatial_features'
            else:view='temporal'
            relation=con.sql(f'SELECT * FROM {view} ORDER BY zone_id')
            rows=[dict(zip(relation.columns,row)) for row in relation.fetchall()]
        self.check_file()
        by_id={row['zone_id']:row for row in add_candidate_features(rows)}
        return [by_id[z] for z in zones]


class TripReplay:
    def __init__(self,config_path,start,end,run_name,batch_size=1000,*,predictor=None,artifact_root=None):
        """Predictor/root injection supports clearly labelled local synthetic tests."""
        self.config_path=Path(config_path).resolve()
        self.config=load_config(self.config_path)
        self.start,self.end=_strict_hour(start),_strict_hour(end)
        if self.start>=self.end or self.end-self.start>timedelta(hours=744):
            raise ValueError('Replay requires an increasing UTC interval of at most 744 elapsed hours')
        if not re.fullmatch(r'[A-Za-z0-9_-]+',run_name):raise ValueError('Use a simple replay run name')
        if type(batch_size) is not int or not 1<=batch_size<=100000:raise ValueError('batch_size must be an integer from 1 to 100000')
        self.batch_size=batch_size
        self.predictor=predictor or load_dashboard_predictor(self.config_path)
        if not isinstance(self.predictor,AnnualPredictor):raise ValueError('Trip replay requires the annual frozen predictor')
        self.bootstrap=self.predictor.history
        if self.start<self.predictor.bundle.training_end or self.end>self.bootstrap.end:
            raise ValueError('Replay interval must follow training and be within confirmed source coverage')
        for gap in self.bootstrap.unavailable:
            if self.start<utc(gap['end']) and self.end>utc(gap['start']):
                raise ValueError('Replay interval intersects unavailable DST/history hours; choose covered hours after recovery')
        source_path=(self.config_path.parent/self.config['ablation']['source_config']).resolve() if 'ablation' in self.config else self.config_path
        source=load_config(source_path)
        self.source=source
        raw,reports=[storage_path(source_path,source,k) for k in ['raw','reports']]
        quality_path=reports/'preprocessing-report.json'
        quality=json.loads(quality_path.read_text())
        if quality['configuration']['data']!=source['data'] or quality['scope_borough']!=source['zones']['borough']:
            raise ValueError('Preprocessing scope/time policy differs from replay sources')
        self.zones=sorted(self.predictor.zones)
        paths=[self.config_path,source_path,quality_path,self.bootstrap.path,Path(__file__)]
        for name in ['cli.py','config.py','features.py','spatial.py','forecast_candidates.py',
                     'annual_prediction.py','prediction.py','modelling.py','ingestion.py','preprocessing.py','time_contract.py',
                     'replay_service.py','api.py','dashboard.py']:
            paths.append(Path(__file__).with_name(name))
        paths.extend(p for p in Path(__file__).with_name('dashboard').iterdir() if p.is_file())
        paths.extend(Path(p) for p in self.predictor.bundle.files)
        if 'ablation' in self.config:
            freeze_path=storage_path(self.config_path,self.config,'artifacts')/'validation-ablation/freeze.json'
            frozen=json.loads(freeze_path.read_text())
            _verified(quality_path,frozen['inputs'][str(quality_path)])
        self.hours={};self.raw_paths={}
        for month in sorted(source['data']['months']):
            calendar=month_hours(month,source['data']['timezone'],source['data']['ambiguous_time_policy'])[2]
            relevant=[r for r in calendar if self.start<=r[0].replace(tzinfo=timezone.utc)<self.end]
            if not relevant:continue
            if len({r[1] for r in calendar})!=len(calendar):
                repeated={local for local,n in Counter(r[1] for r in calendar).items() if n>1}
                if any(r[1] in repeated for r in relevant):raise ValueError('Ambiguous raw event hours cannot be replayed')
            row=next((r for r in quality['months'] if r['month']==month),None)
            if (not row or not all(row['checks'].values()) or not row['coverage']['manifest_verified']
                or not row['coverage']['source_rows_reconciled'] or not set(self.zones)<=set(row['hourly']['zone_ids'])):
                raise ValueError('Monthly ingestion/coverage is unconfirmed')
            path=raw/f'yellow_tripdata_{month}.parquet'
            manifest=verify_local_source(path,source['sources']['trip_url_template'].format(month=month),'trips')
            expected=quality['source_manifests'][path.name]
            if any(manifest[k]!=expected[k] for k in ['sha256','size_bytes','source_url']):
                raise ValueError('Raw source differs from the offline preprocessing identity')
            timestamp_type=manifest['validation']['schema']['tpep_pickup_datetime']
            if timestamp_type not in {'TIMESTAMP','TIMESTAMP_MS','TIMESTAMP_NS','TIMESTAMP_S'} or 'file_row_number' in manifest['validation']['schema']:
                raise ValueError('Raw source violates naive-local timestamp/physical-row identity contract')
            with duckdb.connect() as con:
                relation=con.read_parquet(str(path))
                schema=dict(zip(relation.columns,map(str,relation.types)))
            if schema!=manifest['validation']['schema'] or schema!=expected['validation']['schema']:
                raise ValueError('Raw schema differs from its offline ingestion identity')
            paths += [path,path.with_name(path.name+'.manifest.json')]
            self.raw_paths[month]=(path,timestamp_type)
            for utc_hour,local,offset in relevant:self.hours[utc_hour.replace(tzinfo=timezone.utc)]=(month,local,offset)
        if len(self.hours)!=int((self.end-self.start).total_seconds()/3600):
            raise ValueError('Requested replay hours lack configured confirmed source coverage; no gaps are zero-filled')
        self.inputs=_identity(set(paths))
        self.signatures={Path(p):signature(Path(p)) for p in self.inputs}
        self.identity={'schema_version':'trip-replay-v2','config_path':str(self.config_path),'start':self.start.isoformat(),'end':self.end.isoformat(),
                       'zones':self.zones,'model_id':self.predictor.bundle.model_id,'batch_size':batch_size,
                       'ordering':'UTC hour, exact source local timestamp within its unambiguous hour, physical source row offset',
                       'source_event_identity':'immutable source SHA-256 plus zero-based physical file row; not a real-world trip ID',
                       'inputs':self.inputs,'versions':{name:version(name) for name in ['duckdb','numpy','lightgbm','scipy']}
                       | {'python':platform.python_version(),'python_sqlite':sqlite3.sqlite_version}}
        base=Path(artifact_root).resolve() if artifact_root else storage_path(self.config_path,self.config,'artifacts')/'trip-replay'
        self.directory=base/run_name
        if self.directory.is_symlink() or base.is_symlink():raise ValueError('Replay output must not redirect through a symlink')

    def check_inputs(self):
        if any(signature(p)!=expected for p,expected in self.signatures.items()):
            raise ValueError('Replay input/model/code changed during processing; restore identities before resuming')

    def _connect(self):
        path=self.directory/'state.sqlite3'
        if path.is_symlink():raise ValueError('Replay database must not be a symlink')
        db=sqlite3.connect(path,isolation_level=None)
        if db.execute('PRAGMA quick_check').fetchall()!=[('ok',)]:
            db.close();raise ValueError('Replay database failed its integrity check; preserve it for inspection')
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA foreign_keys=ON')
        db.executescript('''CREATE TABLE IF NOT EXISTS metadata(identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY CHECK(id=1),clock TEXT NOT NULL,cursor_time TEXT,cursor_row INTEGER,status TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pending(zone_id INTEGER PRIMARY KEY,pickup_count INTEGER NOT NULL CHECK(pickup_count>=0));
            CREATE TABLE IF NOT EXISTS forecasts(hour TEXT PRIMARY KEY,response TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS published(hour TEXT,zone_id INTEGER,pickup_count INTEGER NOT NULL CHECK(pickup_count>=0),PRIMARY KEY(hour,zone_id));
            CREATE TABLE IF NOT EXISTS completed(hour TEXT PRIMARY KEY,event_count INTEGER NOT NULL,counts TEXT NOT NULL,offline_counts TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS batches(id INTEGER PRIMARY KEY,hour TEXT NOT NULL,events INTEGER NOT NULL,first_time TEXT NOT NULL,first_row INTEGER NOT NULL,last_time TEXT NOT NULL,last_row INTEGER NOT NULL);''')
        row=db.execute('SELECT identity FROM metadata').fetchone()
        if row:
            if json.loads(row[0])!=self.identity:
                db.close();raise ValueError('Replay identity/configuration/source changed; preserve the run and use a new name')
        else:
            if any(db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] for table in ['progress','pending','forecasts','published','completed','batches']):
                db.close();raise ValueError('Unidentified replay database has existing state; use a new run name')
            with transaction(db):
                db.execute('INSERT INTO metadata VALUES (?)',[json.dumps(self.identity,sort_keys=True)])
                db.execute('INSERT INTO progress VALUES (1,?,NULL,NULL,?)',[self.start.isoformat(),'running'])
                db.executemany('INSERT INTO pending VALUES (?,0)',[(z,) for z in self.zones])
        try:self._validate_state(db)
        except BaseException:
            db.close();raise
        return db

    def _validate_state(self,db):
        """Fail closed on an incomplete or manually altered restart checkpoint."""
        rows=db.execute('SELECT clock,cursor_time,cursor_row,status FROM progress').fetchall()
        if len(rows)!=1:raise ValueError('Invalid replay progress record')
        clock,cursor_time,cursor_row,status=rows[0];clock=_strict_hour(clock)
        pending=dict(db.execute('SELECT zone_id,pickup_count FROM pending'))
        completed=list(db.execute('SELECT hour,event_count,counts,offline_counts FROM completed ORDER BY hour'))
        expected_hours=[(self.start+timedelta(hours=i)).isoformat() for i in range(int((clock-self.start).total_seconds()/3600))]
        if (not self.start<=clock<=self.end or status not in {'running','paused','complete'}
            or (status=='complete' and clock!=self.end) or set(pending)!=set(self.zones)
            or (cursor_time is None)!=(cursor_row is None) or [r[0] for r in completed]!=expected_hours):
            raise ValueError('Replay checkpoint has inconsistent clock, cursor or cohort')
        current=db.execute('SELECT COALESCE(SUM(events),0) FROM batches WHERE hour=?',[clock.isoformat()]).fetchone()[0]
        last=db.execute('SELECT last_time,last_row FROM batches WHERE hour=? ORDER BY id DESC LIMIT 1',[clock.isoformat()]).fetchone()
        if sum(pending.values())!=current or ((cursor_time,cursor_row)!=(last or (None,None))):
            raise ValueError('Replay cursor and pending batch counts disagree')
        for h,n,counts,expected in completed:
            counts=json.loads(counts)
            published={str(z):v for z,v in db.execute('SELECT zone_id,pickup_count FROM published WHERE hour=?',[h])}
            events=db.execute('SELECT COALESCE(SUM(events),0) FROM batches WHERE hour=?',[h]).fetchone()[0]
            if counts!=json.loads(expected) or counts!=published or sum(counts.values())!=n or n!=events:
                raise ValueError('Replay completed-hour checkpoint is inconsistent')
        forecasts={h for h, in db.execute('SELECT hour FROM forecasts')}
        if not set(expected_hours)<=forecasts<=set(expected_hours+[clock.isoformat()] if clock<self.end else expected_hours):
            raise ValueError('Replay forecast checkpoint is inconsistent')
        if db.execute('SELECT COUNT(*) FROM published').fetchone()[0]!=len(completed)*len(self.zones):
            raise ValueError('Replay publications include an incomplete or uncommitted hour')

    def _batch(self,hour,cursor):
        month,local,_=self.hours[hour]
        path,timestamp_type=self.raw_paths[month]
        with duckdb.connect() as con:
            con.execute('SET threads=2');con.execute("SET memory_limit='256MB'")
            con.read_parquet(str(path),file_row_number=True).create_view('raw')
            # A local hour always spans 60 minutes here. Using the next UTC hour's
            # local label would incorrectly include spring's nonexistent 02:xx rows.
            where=f"PULocationID IN ({','.join(map(str,self.zones))}) AND tpep_pickup_datetime>=? AND tpep_pickup_datetime<?"
            parameters=[local,local+timedelta(hours=1)]
            if cursor[0] is not None:
                where+=f' AND (tpep_pickup_datetime>CAST(? AS {timestamp_type}) OR (tpep_pickup_datetime=CAST(? AS {timestamp_type}) AND file_row_number>?))'
                parameters += [cursor[0],cursor[0],cursor[1]]
            return con.execute(f'''SELECT CAST(tpep_pickup_datetime AS VARCHAR),file_row_number,PULocationID
                FROM raw WHERE {where} ORDER BY tpep_pickup_datetime,file_row_number LIMIT ?''',parameters+[self.batch_size+1]).fetchall()

    def _commit_batch(self,db,hour,rows):
        counts=Counter(r[2] for r in rows)
        with transaction(db):
            db.executemany('UPDATE pending SET pickup_count=pickup_count+? WHERE zone_id=?',[(count,z) for z,count in counts.items()])
            db.execute('UPDATE progress SET cursor_time=?,cursor_row=? WHERE id=1',[rows[-1][0],rows[-1][1]])
            db.execute('INSERT INTO batches(hour,events,first_time,first_row,last_time,last_row) VALUES (?,?,?,?,?,?)',
                       [hour.isoformat(),len(rows),rows[0][0],rows[0][1],rows[-1][0],rows[-1][1]])

    def _publish(self,db,hour):
        actual=dict(db.execute('SELECT zone_id,pickup_count FROM pending').fetchall())
        # Offline outcomes are consulted only after raw events for H are exhausted.
        with duckdb.connect() as con:
            rows=con.read_parquet(str(self.bootstrap.path)).filter(f"pickup_hour_utc=TIMESTAMP '{hour.replace(tzinfo=None).isoformat()}'").project('zone_id,pickup_count').fetchall()
        expected=dict(rows)
        if set(expected)!=set(self.zones) or any(v is None for v in expected.values()):
            raise ValueError('Offline hour is unavailable or has an incomplete zone cohort')
        if actual!=expected:
            raise ValueError(f'Replay/offline count mismatch at {hour.isoformat()}; hour remains unpublished')
        self.check_inputs()
        with transaction(db):
            db.executemany('INSERT INTO published VALUES (?,?,?)',[(hour.isoformat(),z,actual[z]) for z in self.zones])
            db.execute('INSERT INTO completed VALUES (?,?,?,?)',[hour.isoformat(),sum(actual.values()),json.dumps(actual,sort_keys=True),json.dumps(expected,sort_keys=True)])
            db.execute('UPDATE pending SET pickup_count=0')
            db.execute('UPDATE progress SET clock=?,cursor_time=NULL,cursor_row=NULL WHERE id=1',[(hour+timedelta(hours=1)).isoformat()])
            if hour+timedelta(hours=1)<self.end:
                self._forecast(db,hour+timedelta(hours=1))
            else:
                db.execute("UPDATE progress SET status='complete' WHERE id=1")
        print(f'Published {hour.isoformat()}: {sum(actual.values()):,} selected-zone events; offline counts match.',flush=True)

    @staticmethod
    def revision(db):
        return sum(db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] for table in ['batches','completed','forecasts'])

    def _forecast(self,db,hour):
        if not db.execute('SELECT 1 FROM forecasts WHERE hour=?',[hour.isoformat()]).fetchone():
            replay=AnnualPredictor(self.predictor.bundle,ReplayHistory(self.bootstrap,db,self.start))
            response=replay.predict(hour)
            self.check_inputs()
            db.execute('INSERT INTO forecasts VALUES (?,?)',[hour.isoformat(),json.dumps(response,default=lambda v:v.isoformat())])

    def run(self,max_batches=None,*,prepare_only=False,expected_revision=None,stop_after_hour=False):
        if max_batches is not None and (type(max_batches) is not int or max_batches<1):raise ValueError('max_batches must be a positive integer')
        self.directory.mkdir(parents=True,exist_ok=True)
        with (self.directory/'.writer.lock').open('a') as lock:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError as exc:raise ValueError('Another process is writing this replay run') from exc
            db=self._connect()
            try:
                if expected_revision is not None and expected_revision!=self.revision(db):
                    raise PredictionError('replay_advanced','Replay has changed. Refresh before processing another batch.',409)
                clock=utc(db.execute('SELECT clock FROM progress').fetchone()[0]);used=0
                if clock<self.end:
                    with transaction(db):db.execute("UPDATE progress SET status='running' WHERE id=1")
                while clock<self.end:
                    self.check_inputs()
                    with transaction(db):self._forecast(db,clock)
                    if prepare_only:
                        with transaction(db):db.execute("UPDATE progress SET status='paused' WHERE id=1")
                        break
                    cursor=db.execute('SELECT cursor_time,cursor_row FROM progress').fetchone()
                    batch=self._batch(clock,cursor)
                    self.check_inputs()
                    rows=batch[:self.batch_size]
                    if rows:
                        self._commit_batch(db,clock,rows);used+=1
                        print(f'Committed batch: {len(rows):,} events at {clock.isoformat()}; cursor row {rows[-1][1]}.',flush=True)
                    if len(batch)<=self.batch_size:
                        self._publish(db,clock)
                        clock+=timedelta(hours=1)
                        if stop_after_hour:break
                    if max_batches is not None and used>=max_batches:break
                if clock>=self.end:
                    with transaction(db):db.execute("UPDATE progress SET status='complete' WHERE id=1")
                else:
                    with transaction(db):db.execute("UPDATE progress SET status='paused' WHERE id=1")
                self.check_inputs()
                report=self._report(db)
                # A replaceable summary, not a checkpoint: SQLite remains authoritative.
                write_json(self.directory/'report.json',report)
                return report
            finally:db.close()

    def _report(self,db):
        clock,_,_,status=db.execute('SELECT clock,cursor_time,cursor_row,status FROM progress').fetchone()
        completed=[{'hour':h,'event_count':count,'counts':json.loads(counts),'offline_counts':json.loads(expected),'counts_match':json.loads(counts)==json.loads(expected)}
                   for h,count,counts,expected in db.execute('SELECT * FROM completed ORDER BY hour')]
        return {'reported_at_utc':utc_now(),'status':status,'clock':clock,'run_directory':str(self.directory),
                'events_committed':db.execute('SELECT COALESCE(SUM(events),0) FROM batches').fetchone()[0],
                'batches_committed':db.execute('SELECT COUNT(*) FROM batches').fetchone()[0],
                'pending_events':db.execute('SELECT COALESCE(SUM(pickup_count),0) FROM pending').fetchone()[0],
                'hours_completed':len(completed),'hours':completed,
                'forecast_hours':[h for h, in db.execute('SELECT hour FROM forecasts ORDER BY hour')],
                'forecasts':[json.loads(response) for response, in db.execute('SELECT response FROM forecasts ORDER BY hour')],
                'source_identity':self.identity,
                'notes':['Forecast H is checkpointed before consuming H events. Only completed, reconciled publications enter later forecasts.',
                         'Bootstrap history is restricted to hours strictly before replay start; no later offline observations are forecast inputs.',
                         'Identical raw rows are retained. File SHA plus physical row tracks replay delivery, not unique real-world trips.',
                         'Counts cover frozen selected zones and approved pickup/time scope; invalid/out-of-scope raw rows are not replayed.',
                         'SQLite transactions atomically commit cursor and counts. report.json is regenerated and is not restart authority.',
                         'This is deterministic historical replay, not a live feed or new model evaluation.']}
