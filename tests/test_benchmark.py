"""Synthetic benchmark isolation, resource-worker and loopback HTTP measurement cases."""

from datetime import timedelta
import json
from pathlib import Path
import time

import pytest

from streamcast import benchmark as bench
from streamcast.benchmark_worker import operation,usage
from streamcast.ingestion import sha256
from streamcast.prediction import load_predictor
from test_trip_replay import fixture_project
from service_fixtures import native_bundle,HOUR


def project(tmp_path,api=False):
    config,predictor,start=fixture_project(tmp_path)
    config.write_text(config.read_text().replace('count = 20','count = 2')+
        '\n[features]\nlags_hours=[1,2,24,168]\nrolling_windows_hours=[3,6,24]\nrolling_shift_hours=1\ncoverage_history_policy="require_contiguous_lookback"\n')
    config.write_text(config.read_text().replace('selection = "training_pickup_volume"','selection = "training_pickup_volume"\nselection_tie_break="location_id_ascending"'))
    path=config.with_name('benchmark.toml')
    path.write_text(f'''[benchmark]
source_config="pilot.toml"
serving_config="pilot.toml"
output_root="../artifacts/benchmarks"
month_counts=[1]
repetitions=1
stage_timeout_seconds=30
[split]
method="chronological_whole_hours"
rounding="cumulative_floor"
train_fraction=0.7
validation_fraction=0.15
test_fraction=0.15
[replay]
start="{start.isoformat()}"
end="{(start+timedelta(hours=3)).isoformat()}"
batch_size=2
[api]
enabled={str(api).lower()}
warmup_requests=1
requests_per_condition=4
concurrency=[1,2]
startup_timeout_seconds=15
request_timeout_seconds=5
warm_p95_target_ms=500
''')
    return path,config,predictor


def test_quantiles_are_explicit_linear_interpolation_and_empty_is_unknown():
    assert bench.quantile([40,10,20,30],.5)==25
    assert bench.quantile([10,20],.95)==19.5
    assert bench.summary([])=={'n':0,'min':None,'p50':None,'p95':None,'max':None}
    assert bench.summary([3])['p95']==3


@pytest.mark.parametrize('change',[
    ('output_root="../artifacts/benchmarks"','output_root="../data/raw"'),
    ('month_counts=[1]','month_counts=[1,1]'),
    ('month_counts=[1]','month_counts=[2]'),
    ('repetitions=1','repetitions=true'),
    ('concurrency=[1,2]','concurrency=[1,5]'),
    ('train_fraction=0.7','train_fraction=0.8'),
    ('request_timeout_seconds=5','request_timeout_seconds=0'),
])
def test_invalid_protocol_refuses_before_creating_output(tmp_path,change):
    path,_,_=project(tmp_path)
    path.write_text(path.read_text().replace(*change))
    with pytest.raises(ValueError):bench.run_benchmark(path,'invalid')
    assert not (tmp_path/'artifacts/benchmarks/invalid').exists()


def test_symlink_output_cannot_redirect_into_existing_results(tmp_path):
    path,_,_=project(tmp_path)
    (tmp_path/'artifacts').mkdir();(tmp_path/'artifacts/benchmarks').symlink_to(tmp_path/'data/processed',target_is_directory=True)
    with pytest.raises(ValueError,match='symlinks'):bench.protocol(path,'redirect')


def test_isolated_preparation_workers_reports_preservation_and_existing_run_refusal(tmp_path,monkeypatch):
    path,source,predictor=project(tmp_path)
    original=sha256(tmp_path/'data/processed/hourly-demand-2025-01.parquet')
    raw_hash=sha256(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet')
    real=bench.measure_stage
    def measured(job,directory,timeout):
        if job['stage']!='replay':return real(job,directory,timeout)
        # Replay itself has separate process/resource tests; this labelled
        # synthetic model is deliberately injected only into this unit test.
        from streamcast.trip_replay import TripReplay
        spec=job['replay'];report=TripReplay(source,spec['start'],spec['end'],'replay',spec['batch_size'],predictor=predictor,artifact_root=Path(job['workspace'])).run()
        return {'stage':'replay','status':'complete','elapsed_seconds':.01,'process_elapsed_seconds':.02,**usage(),
                'details':{'counts_match':True,'forecast':report['forecasts'][-1]}}
    monkeypatch.setattr(bench,'measure_stage',measured)
    report=bench.run_benchmark(path,'synthetic')
    assert report['status']=='complete',report.get('error')
    directory=Path(report['directory'])
    assert report['preservation']['unchanged']
    assert (directory/'plan.json').exists() and (directory/'report.md').exists()
    assert '3475226' not in (directory/'report.md').read_text()  # No real findings in fixtures.
    assert 'Source verification is an extra' in (directory/'report.md').read_text()
    assert (directory/'stages.csv').read_text().count('\n')==6
    assert sha256(tmp_path/'data/processed/hourly-demand-2025-01.parquet')==original
    assert sha256(tmp_path/'data/raw/yellow_tripdata_2025-01.parquet')==raw_hash
    assert all(s['peak_rss_bytes']>0 for s in report['stages'])
    for stage in report['stages'][:4]:assert stage['process_elapsed_seconds']>=stage['elapsed_seconds']
    with pytest.raises(FileExistsError):bench.run_benchmark(path,'synthetic')


def test_failed_source_worker_stops_downstream_and_reports_failure(tmp_path):
    path,_,_=project(tmp_path)
    (tmp_path/'data/raw/yellow_tripdata_2025-01.parquet.manifest.json').unlink()
    report=bench.run_benchmark(path,'missing-input')
    assert report['status']=='failed' and len(report['stages'])==1
    assert report['stages'][0]['status']=='failed' and report['stages'][0]['returncode']!=0
    assert report['preservation']['unchanged']
    assert not (Path(report['directory'])/'pipeline-01m-r1/preprocess').exists()


def test_worker_failure_is_not_a_successful_timing_sample(tmp_path):
    directory=tmp_path/'worker'
    result=bench.measure_stage({'stage':'invalid','serving_config':'not-used'},directory,timeout=10)
    assert result['status']=='failed' and result['returncode']!=0
    assert result['peak_rss_bytes']>0 and (directory/'worker.log').exists()


def test_changed_protected_file_invalidates_otherwise_successful_measurement(tmp_path,monkeypatch):
    path,_,_=project(tmp_path);raw=tmp_path/'data/raw/yellow_tripdata_2025-01.parquet'
    def damage(job,directory,timeout):
        raw.write_bytes(b'explicit synthetic corruption')
        return {'stage':job['stage'],'status':'failed','error':'synthetic failure'}
    monkeypatch.setattr(bench,'measure_stage',damage)
    report=bench.run_benchmark(path,'mutation')
    assert report['status']=='failed' and not report['preservation']['unchanged']
    assert str(raw) in report['preservation']['changed_paths']


def test_real_loopback_http_records_cold_warm_concurrency_and_server_rss(tmp_path):
    config,_,_=native_bundle(tmp_path)
    predictor=load_predictor(config);expected=predictor.predict(HOUR)
    expected=json.loads(json.dumps(expected,default=lambda x:x.isoformat()))
    settings={'startup_timeout_seconds':15,'request_timeout_seconds':5,'warmup_requests':1,
              'requests_per_condition':4,'concurrency':[1,2],'warm_p95_target_ms':500}
    result=bench.measure_api({'serving_config':str(config),'workspace':str(tmp_path),'replay':{}},tmp_path/'api',settings,'exploration','/predict',expected)
    assert result['status']=='complete',result
    assert len(result['requests'])==10 and all(r['success'] and r['elapsed_ms']>0 for r in result['requests'])
    assert len([r for r in result['requests'] if r['phase']=='first_request'])==1
    assert len([r for r in result['requests'] if r['phase']=='warmup'])==1
    assert result['worker']['peak_rss_bytes']>0 and result['returncode']==0
    assert all(b['successes']==4 and b['successful_requests_per_second']>0 for b in result['bursts'])


def test_api_failure_samples_are_retained_and_warm_load_is_not_run(tmp_path):
    config,_,_=native_bundle(tmp_path);predictor=load_predictor(config)
    expected=json.loads(json.dumps(predictor.predict(HOUR),default=lambda x:x.isoformat()))
    expected['model_id']='explicitly-wrong-synthetic-model'
    settings={'startup_timeout_seconds':15,'request_timeout_seconds':5,'warmup_requests':1,
              'requests_per_condition':4,'concurrency':[1],'warm_p95_target_ms':500}
    result=bench.measure_api({'serving_config':str(config),'workspace':str(tmp_path),'replay':{}},tmp_path/'api',settings,'exploration','/predict',expected)
    assert result['status']=='failed' and len(result['requests'])==1
    assert not result['requests'][0]['success'] and result['requests'][0]['http_status']==200


def test_timed_out_owned_worker_is_stopped_and_not_reported_complete(tmp_path,monkeypatch):
    import subprocess,sys
    children=[]
    def launch(job,directory):
        log=(directory/'worker.log').open('wb')
        process=subprocess.Popen([sys.executable,'-c','import time; time.sleep(20)'],stdout=log,stderr=subprocess.STDOUT)
        children.append(process)
        return process,log
    monkeypatch.setattr(bench,'_launch',launch)
    result=bench.measure_stage({'stage':'synthetic-timeout'},tmp_path/'timeout',.05)
    assert result['timed_out'] and result['status']=='failed' and children[0].poll() is not None


def test_latency_reports_exclude_warmup_and_do_not_hide_failed_requests(tmp_path):
    report={'status':'failed','finished_at_utc':'2026-12-21T00:00:00Z','protocol_sha256':'synthetic',
            'protocol':{'api':{'concurrency':[1],'warm_p95_target_ms':500}},'hardware':{
                'cpu_model':'synthetic','allowed_cpus':1,'python':'synthetic','platform':'synthetic','memory':{}},
            'stages':[],'api':[{'mode':'exploration','route':'/predict','repetition':1,'status':'failed','startup_seconds':.5,
                'worker':{'peak_rss_bytes':1048576},'requests':[
                    {'phase':'first_request','concurrency':1,'request':0,'success':True,'elapsed_ms':30},
                    {'phase':'warmup','concurrency':1,'request':0,'success':True,'elapsed_ms':999},
                    {'phase':'warm','concurrency':1,'request':0,'success':True,'elapsed_ms':10},
                    {'phase':'warm','concurrency':1,'request':1,'success':False,'elapsed_ms':1,'error':'synthetic'}]}]}
    bench.render_report(report,tmp_path)
    warm=next(r for r in report['latency_summary'] if r['phase']=='warm')
    assert warm['n']==1 and warm['p95']==10 and warm['failures']==1 and warm['target_met'] is None
    assert 'warmup' in (tmp_path/'api-requests.csv').read_text() and 'synthetic' in (tmp_path/'api-requests.csv').read_text()
    assert json.loads((tmp_path/'report.json').read_text())['status']=='failed'
