"""Internal fresh-process benchmark stages. Never changes frozen experiment paths."""

import argparse
import json
from pathlib import Path
import resource
import socket
import sys
import time
import traceback

from streamcast.ingestion import write_json


def usage():
    r=resource.getrusage(resource.RUSAGE_SELF)
    factor=1 if sys.platform=='darwin' else 1024 if sys.platform.startswith('linux') else None
    return {'peak_rss_bytes':int(r.ru_maxrss*factor) if factor else None,
            'memory_method':'resource.RUSAGE_SELF.ru_maxrss; entire fresh worker lifetime, including native allocations',
            'memory_unavailable_reason':None if factor else 'ru_maxrss unit is not established on this platform',
            'cpu_user_seconds':r.ru_utime,'cpu_system_seconds':r.ru_stime}


def operation(job):
    stage=job['stage'];config_path=Path(job.get('pipeline_config',job['serving_config']))
    if stage=='source_verification':
        from streamcast.config import load_config,storage_path
        from streamcast.preprocessing import verify_local_source
        config=load_config(config_path);raw=storage_path(config_path,config,'raw')
        records=[]
        for name,url,kind in [('taxi_zone_lookup.csv',config['sources']['zone_lookup_url'],'lookup')]+[
                (f'yellow_tripdata_{month}.parquet',config['sources']['trip_url_template'].format(month=month),'trips') for month in config['data']['months']]:
            m=verify_local_source(raw/name,url,kind)
            records.append({'file':name,'size_bytes':m['size_bytes'],'rows':m['validation']['rows'],'sha256':m['sha256'],
                            'source_url':m['source_url'],'acquisition_completed_utc':m.get('acquisition_completed_utc'),
                            'fixture':m.get('fixture')})
        return {'files':records,'input_bytes':sum(r['size_bytes'] for r in records),
                'raw_rows':sum(r['rows'] for r in records if r['file'].endswith('.parquet'))}
    if stage=='preprocess':
        from streamcast.preprocessing import preprocess
        report=preprocess(config_path)
        if not all(all(m['checks'].values()) for m in report['months']):raise ValueError('Preprocessing reconciliation failed')
        return {'raw_rows':sum(m['raw_rows'] for m in report['months']),
                'retained_rows':sum(m['retained_pickups'] for m in report['months']),
                'excluded_rows':sum(m['excluded_rows'] for m in report['months']),
                'hourly_rows':sum(m['hourly']['rows'] for m in report['months']),
                'checks_passed':all(all(m['checks'].values()) for m in report['months'])}
    if stage=='split':
        from streamcast.splitting import prepare_splits
        report=prepare_splits(config_path)
        return {'hours':report['total_hours'],'selected_zones':report['selected_zone_ids_in_training_rank_order'],
                'boundaries':report['splits']}
    if stage=='features':
        from streamcast.features import generate_features
        report=generate_features(config_path)
        return {'selected_zones':report['selected_zone_ids'],'splits':report['splits'],
                'eligible_rows':sum(s['eligible_rows'] for s in report['splits'])}
    if stage=='replay':
        from streamcast.trip_replay import TripReplay
        spec=job['replay']
        runner=TripReplay(Path(job['serving_config']),spec['start'],spec['end'],'replay',spec['batch_size'],artifact_root=Path(job['workspace']))
        report=runner.run()
        return {'events':report['events_committed'],'batches':report['batches_committed'],'hours':report['hours_completed'],
                'counts_match':all(h['counts_match'] for h in report['hours']),
                'forecast':report['forecasts'][-1],'zones':runner.zones}
    raise ValueError('Unknown benchmark stage')


def api_server(job):
    """The load generator is the parent process; RSS here is server-only."""
    import uvicorn
    from streamcast.api import create_app
    kwargs={}
    if job['mode']=='replay':
        from streamcast.replay_service import ReplayService
        from streamcast.trip_replay import TripReplay
        def attach(path,name,predictor):
            spec=job['replay']
            return ReplayService(TripReplay(path,spec['start'],spec['end'],'replay',spec['batch_size'],
                                           predictor=predictor,artifact_root=Path(job['workspace'])))
        kwargs={'replay_run':'replay','replay_loader':attach}
    app=create_app(Path(job['serving_config']),**kwargs)
    from threading import Event,Thread
    finished=Event()
    server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',log_level='warning',access_log=False))
    def watch_stop():
        while not finished.wait(.05):
            if Path(job['stop_file']).exists():
                server.should_exit=True
                return
    with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        sock.bind(('127.0.0.1',0));sock.listen(128)
        write_json(Path(job['connection_file']),{'host':'127.0.0.1','port':sock.getsockname()[1]})
        watcher=Thread(target=watch_stop,daemon=True);watcher.start()
        try:server.run(sockets=[sock])
        finally:finished.set();watcher.join(timeout=1)
    return {'mode':job['mode']}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--job',type=Path,required=True)
    args=parser.parse_args();job=json.loads(args.job.read_text());started=time.perf_counter()
    result={'stage':job['stage'],'status':'failed'}
    try:
        result['details']=api_server(job) if job['stage']=='api_server' else operation(job)
        result['status']='complete'
    except BaseException as exc:
        result['error']=f'{type(exc).__name__}: {exc}'
        traceback.print_exc()
    finally:
        result.update(elapsed_seconds=time.perf_counter()-started,**usage())
        write_json(Path(job['result_file']),result)
    return 0 if result['status']=='complete' else 2


if __name__=='__main__':
    raise SystemExit(main())
