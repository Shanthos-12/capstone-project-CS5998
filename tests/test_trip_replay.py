"""Synthetic raw trips only: transactional replay, reconciliation and leakage boundaries."""

from datetime import timedelta
import fcntl
import json
import sqlite3

import duckdb
import pytest

from streamcast.annual_prediction import AnnualHistory, AnnualPredictor
from streamcast.cli import main
from streamcast.forecast_candidates import HOLIDAY_FEATURES, TREND_FEATURES
from streamcast.ingestion import sha256
from streamcast.modelling import TEMPORAL, SPATIAL
from streamcast.prediction import ModelBundle, PredictionError, utc
from streamcast.preprocessing import month_hours, preprocess
from streamcast.trip_replay import ReplayHistory, TripReplay, transaction
from test_preprocessing import make_project, stamp_manifest


class LagModel:
    def predict(self, values, num_threads=1):
        names=TEMPORAL+SPATIAL+HOLIDAY_FEATURES+TREND_FEATURES
        return values[:,names.index('lag_1h')]+.5*values[:,names.index('neighbour_sum_1h')]+.125


def fixture_project(tmp_path, *, month='2025-01', start='2025-01-09T05:00:00Z', events=None, nanos=False):
    if events is None:
        events=[('2025-01-08 23:15:00',None,1,None,None,None),
                ('2025-01-08 23:15:00',None,1,None,None,None),
                ('2025-01-08 23:30:00',None,2,None,None,None),
                # Deliberately unsorted, tied and identical values; all retained.
                ('2025-01-09 00:40:00',None,1,None,None,None),
                ('2025-01-09 00:05:00',None,2,None,None,None),
                ('2025-01-09 00:05:00',None,2,None,None,None),
                ('2025-01-09 00:05:00',None,1,None,None,None),
                ('2025-01-09 00:59:59.999999',None,2,None,None,None),
                ('2025-01-09 01:00:00',None,1,None,None,None),
                ('2025-01-09 01:20:00',None,1,None,None,None),
                ('2025-01-09 00:10:00',None,999,None,None,None),
                (None,None,1,None,None,None)]
    config=make_project(tmp_path,months=(month,),events={month:events},ambiguous_policy='quarantine_hours')
    raw=tmp_path/f'data/raw/yellow_tripdata_{month}.parquet'
    if nanos:
        replacement=raw.with_suffix('.tmp.parquet')
        with duckdb.connect() as con:
            con.read_parquet(str(raw),file_row_number=True).create_view('source')
            con.sql("""SELECT * EXCLUDE(file_row_number) REPLACE(
                CASE WHEN tpep_pickup_datetime=TIMESTAMP '2025-01-09 00:05:00' AND PULocationID=2
                THEN CAST('2025-01-09 00:05:00.000000001' AS TIMESTAMP_NS)
                ELSE CAST(tpep_pickup_datetime AS TIMESTAMP_NS) END AS tpep_pickup_datetime)
                FROM source ORDER BY file_row_number""").write_parquet(str(replacement))
        replacement.replace(raw)
        stamp_manifest(raw,f'https://example.invalid/yellow_tripdata_{month}.parquet','trips')
    preprocess(config)
    hours=month_hours(month,'America/New_York','quarantine_hours')[2]
    first=utc(hours[0][0].isoformat()+'Z');end=utc(hours[-1][0].isoformat()+'Z')+timedelta(hours=1)
    start=utc(start)
    names=TEMPORAL+SPATIAL+HOLIDAY_FEATURES+TREND_FEATURES
    bundle=ModelBundle(LagModel(),'synthetic/spatial_holiday_trend',names,{'1':0,'2':1},
                       {'neighbours':{'1':[2],'2':[1]}},[1,2,24,168],[3,6,24],
                       'annual-forecast-v1',first,start,{},1)
    history=AnnualHistory(tmp_path/f'data/processed/hourly-demand-{month}.parquet',first,end,{1:'Synthetic A',2:'Synthetic B'})
    return config,AnnualPredictor(bundle,history),start


def runner(project, name='sample', *, batch_size=2, hours=3):
    config,predictor,start=project
    return TripReplay(config,start.isoformat(),(start+timedelta(hours=hours)).isoformat(),name,batch_size,
                      predictor=predictor,artifact_root=config.parent.parent/'replays')


def rows(replay, table):
    with sqlite3.connect(replay.directory/'state.sqlite3') as db:
        return db.execute(f'SELECT * FROM {table}').fetchall()


def test_batched_restart_equals_uninterrupted_retains_duplicates_and_zero_hour(tmp_path):
    project=fixture_project(tmp_path)
    original_sha=sha256(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet')
    paused=runner(project).run(max_batches=1)
    assert paused['status']=='paused' and paused['pending_events']==2 and paused['hours_completed']==0
    assert paused['events_committed']==2 and len(paused['forecasts'])==1
    # The disposable JSON summary is not the restart authority.
    (runner(project).directory/'report.json').write_text('interrupted export')
    resumed=runner(project).run()
    reference=runner(project,'reference').run()
    assert resumed['status']=='complete' and resumed['pending_events']==0
    assert resumed['events_committed']==7 and resumed['batches_committed']==4 and resumed['hours_completed']==3
    assert resumed['hours']==reference['hours'] and resumed['forecasts']==reference['forecasts']
    assert [h['counts'] for h in resumed['hours']]==[{'1':2,'2':3},{'1':2,'2':0},{'1':0,'2':0}]
    assert all(h['counts_match'] for h in resumed['hours'])
    assert resumed['forecasts'][0]['predictions'][0]['predicted_pickups']==2.625
    assert resumed['forecasts'][1]['predictions'][0]['predicted_pickups']==3.625
    repeated=runner(project).run()
    assert repeated['events_committed']==7 and repeated['batches_committed']==4
    assert repeated['forecasts']==resumed['forecasts']
    assert sha256(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet')==original_sha


@pytest.mark.parametrize('after_commit',[False,True])
def test_abrupt_failure_before_or_after_atomic_batch_commit_resumes_exactly(tmp_path,after_commit):
    project=fixture_project(tmp_path);replay=runner(project)
    real=replay._commit_batch
    def crash(db,hour,batch):
        if after_commit:
            real(db,hour,batch)
            raise RuntimeError('Synthetic crash after durable commit')
        with transaction(db):
            db.execute('UPDATE pending SET pickup_count=pickup_count+99')
            db.execute("UPDATE progress SET cursor_time='bad',cursor_row=999")
            raise RuntimeError('Synthetic crash during batch transaction')
    replay._commit_batch=crash
    with pytest.raises(RuntimeError,match='Synthetic crash'):replay.run()
    assert sum(r[1] for r in rows(replay,'pending'))==(2 if after_commit else 0)
    report=runner(project).run()
    assert report['events_committed']==7 and report['hours_completed']==3
    assert all(h['counts_match'] for h in report['hours'])


def test_offline_disagreement_does_not_publish_or_advance_clock(tmp_path):
    config,predictor,start=fixture_project(tmp_path)
    path=predictor.history.path;replacement=path.with_suffix('.tmp.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view('source')
        con.sql(f"SELECT * REPLACE(CASE WHEN zone_id=1 AND pickup_hour_utc=TIMESTAMP '{start.replace(tzinfo=None)}' THEN 900 ELSE pickup_count END AS pickup_count) FROM source").write_parquet(str(replacement))
    replacement.replace(path)
    predictor.history=AnnualHistory(path,predictor.history.start,predictor.history.end,predictor.history.zone_names)
    replay=runner((config,predictor,start))
    with pytest.raises(ValueError,match='count mismatch'):replay.run()
    assert rows(replay,'published')==[] and rows(replay,'completed')==[]
    assert rows(replay,'progress')[0][1]==start.isoformat()
    assert sum(r[1] for r in rows(replay,'pending'))==5


def test_failure_after_hour_publication_resumes_at_next_forecast(tmp_path):
    project=fixture_project(tmp_path);replay=runner(project)
    publish=replay._publish
    def crash(db,hour):
        publish(db,hour)
        raise RuntimeError('Synthetic crash after publishing completed hour')
    replay._publish=crash
    with pytest.raises(RuntimeError,match='after publishing'):replay.run()
    assert rows(replay,'progress')[0][1]==(project[2]+timedelta(hours=1)).isoformat()
    assert sum(r[1] for r in rows(replay,'pending'))==0
    report=runner(project).run()
    assert report['events_committed']==7 and report['hours_completed']==3
    assert report['forecasts'][1]['predictions'][0]['predicted_pickups']==3.625


def test_pending_events_never_enter_current_forecast_and_next_hour_requires_publication(tmp_path):
    project=fixture_project(tmp_path);replay=runner(project);report=replay.run(max_batches=1)
    with sqlite3.connect(replay.directory/'state.sqlite3',isolation_level=None) as db:
        history=ReplayHistory(project[1].history,db,project[2])
        predictor=AnnualPredictor(project[1].bundle,history)
        response=predictor.predict(project[2])
        assert json.loads(json.dumps(response,default=lambda v:v.isoformat()))==report['forecasts'][0]
        with pytest.raises(PredictionError,match='replay clock'):predictor.predict(project[2]+timedelta(hours=1))
        # Deliberately synthetic publication differs from offline H: ensure the
        # new lag is read from committed replay counts, never offline future rows.
        with transaction(db):
            db.executemany('INSERT INTO published VALUES (?,?,?)',[(project[2].isoformat(),1,77),(project[2].isoformat(),2,88)])
            db.execute('UPDATE progress SET clock=?',[(project[2]+timedelta(hours=1)).isoformat()])
        features=predictor.features(project[2]+timedelta(hours=1))
        assert features[0]['lag_1h']==77 and features[0]['neighbour_sum_1h']==88
        assert all('pickup_count' not in f for f in features)


@pytest.mark.parametrize('change',['batch_size','raw_missing','manifest_missing','checkpoint'])
def test_changed_identity_missing_inputs_and_inconsistent_checkpoint_refuse_resume(tmp_path,change):
    project=fixture_project(tmp_path);replay=runner(project);replay.run(max_batches=1)
    committed=rows(replay,'batches')
    if change=='raw_missing':(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet').unlink()
    elif change=='manifest_missing':(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet.manifest.json').unlink()
    elif change=='checkpoint':
        with sqlite3.connect(replay.directory/'state.sqlite3') as db:db.execute('UPDATE pending SET pickup_count=pickup_count+1')
    with pytest.raises(ValueError):runner(project,batch_size=1 if change=='batch_size' else 2).run()
    assert rows(replay,'batches')==committed


def test_exact_source_nanosecond_cursor_and_ties_resume_without_loss(tmp_path):
    project=fixture_project(tmp_path,nanos=True)
    report=runner(project,batch_size=1).run(max_batches=2)
    progress=rows(runner(project,batch_size=1),'progress')[0]
    assert progress[2].endswith('000000001')
    assert report['pending_events']==2
    final=runner(project,batch_size=1).run()
    assert final['events_committed']==7 and all(h['counts_match'] for h in final['hours'])


def test_spring_forward_uses_real_utc_hours_and_excludes_nonexistent_local_events(tmp_path):
    project=fixture_project(tmp_path,month='2025-03',start='2025-03-09T06:00:00Z',events=[
        ('2025-03-09 01:30:00',None,1,None,None,None),
        ('2025-03-09 02:30:00',None,1,None,None,None),
        ('2025-03-09 03:30:00',None,2,None,None,None)])
    report=runner(project,hours=2).run()
    assert report['events_committed']==2 and report['hours_completed']==2
    assert [h['counts'] for h in report['hours']]==[{'1':1,'2':0},{'1':0,'2':1}]


def test_autumn_fold_and_unavailable_history_are_rejected(tmp_path):
    project=fixture_project(tmp_path,month='2025-11',start='2025-11-02T05:00:00Z',events=[])
    with pytest.raises(ValueError,match='Ambiguous'):runner(project,hours=2)
    project[1].history.unavailable=[{'start':project[2].isoformat(),'end':(project[2]+timedelta(hours=169)).isoformat()}]
    with pytest.raises(ValueError,match='unavailable DST/history'):runner(project,hours=1)


def test_only_one_writer_per_run(tmp_path):
    project=fixture_project(tmp_path);replay=runner(project)
    replay.directory.mkdir(parents=True)
    with (replay.directory/'.writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with pytest.raises(ValueError,match='Another process'):replay.run()
    assert replay.run()['status']=='complete'


def test_cli_replay_runs_and_reports_isolated_output(tmp_path,monkeypatch,capsys):
    project=fixture_project(tmp_path);replay=runner(project)
    monkeypatch.setattr('streamcast.trip_replay.TripReplay',lambda *args,**kwargs:replay)
    assert main(['replay-trips','--config',str(project[0]),'--start',project[2].isoformat(),
                 '--end',(project[2]+timedelta(hours=3)).isoformat(),'--run-name','sample','--batch-size','2','--max-batches','1'])==0
    assert 'Replay paused: 2 events; 1 batches; 0 reconciled hours; 2 pending events.' in capsys.readouterr().out
