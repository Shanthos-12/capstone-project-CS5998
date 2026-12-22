"""Isolated pipeline and real loopback HTTP benchmarks; no model fitting or scoring.

Run: python -m streamcast.benchmark --config configs/benchmark-step7a-v1.toml --run-name NAME
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import csv
from datetime import datetime,timedelta
import http.client
from importlib.metadata import version
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import time
import tomllib

from streamcast.config import load_config,storage_path
from streamcast.ingestion import sha256,utc_now,write_json


STAGES=('source_verification','preprocess','split','features')


def quantile(values,q):
    if not values:return None
    ordered=sorted(values);pos=(len(ordered)-1)*q;lo=math.floor(pos);hi=math.ceil(pos)
    return ordered[lo]+(ordered[hi]-ordered[lo])*(pos-lo)


def summary(values):
    return {'n':len(values),'min':min(values) if values else None,'p50':quantile(values,.5),
            'p95':quantile(values,.95),'max':max(values) if values else None}


def no_symlink(path):
    if any(p.is_symlink() for p in [path,*path.parents]):raise ValueError(f'Benchmark paths must not traverse symlinks: {path}')


def protocol(path,run_name):
    path=Path(path).resolve()
    with path.open('rb') as handle:config=tomllib.load(handle)
    if not re.fullmatch(r'[A-Za-z0-9_-]+',run_name):raise ValueError('Use a simple new benchmark run name')
    b=config['benchmark'];source_path=(path.parent/b['source_config']).resolve();serving_path=(path.parent/b['serving_config']).resolve()
    source=load_config(source_path);serving=load_config(serving_path)
    for value,lo,hi,name in [(b['repetitions'],1,10,'repetitions'),(b['stage_timeout_seconds'],1,7200,'stage timeout')]:
        if type(value) is not int or not lo<=value<=hi:raise ValueError(f'Invalid {name}')
    counts=b['month_counts']
    if not counts or len(counts)!=len(set(counts)) or any(type(n) is not int or not 1<=n<=len(source['data']['months']) for n in counts):
        raise ValueError('month_counts must be distinct available positive prefix lengths')
    months=sorted(source['data']['months'])
    for a,z in zip(months,months[1:]):
        year,month=map(int,a.split('-'));expected=f'{year+1:04d}-01' if month==12 else f'{year:04d}-{month+1:02d}'
        if z!=expected:raise ValueError('Benchmark source months must be contiguous')
    # A fixed benchmark namespace prevents configuration from targeting saved outputs.
    allowed=source_path.parent.parent/'artifacts/benchmarks';root=path.parent/b['output_root']
    no_symlink(allowed);no_symlink(root)
    root=root.resolve();allowed=allowed.resolve()
    if not root.is_relative_to(allowed):raise ValueError('Output root must be inside the source project artifacts/benchmarks namespace')
    for cp,c in [(source_path,source),(serving_path,serving)]:
        for key in ['raw','processed','reports','artifacts']:
            if key not in c['storage']:continue
            protected=storage_path(cp,c,key)
            if (root==protected or protected.is_relative_to(root) or (root.is_relative_to(protected) and key!='artifacts')):
                raise ValueError('Benchmark output overlaps protected data or experiment outputs')
    # Validate the benchmark-only split and history settings before creating outputs.
    from streamcast.features import feature_settings
    from streamcast.preprocessing import month_hours
    from streamcast.splitting import split_intervals
    feature_settings(source)
    split_intervals([h[0] for h in month_hours(months[0],source['data']['timezone'],source['data']['ambiguous_time_policy'])[2]],config['split'],source['data']['timezone'])
    replay=config['replay'];start=_utc(replay['start']);end=_utc(replay['end'])
    if (start.minute or start.second or start.microsecond or end.minute or end.second or end.microsecond
        or not start<end or end-start>timedelta(hours=744) or type(replay['batch_size']) is not int or not 1<=replay['batch_size']<=100000):
        raise ValueError('Invalid covered replay interval or batch size')
    api=config['api']
    if type(api['enabled']) is not bool:raise ValueError('api.enabled must be boolean')
    for key,lo,hi in [('warmup_requests',0,100),('requests_per_condition',1,5000),('startup_timeout_seconds',1,600),('request_timeout_seconds',1,600)]:
        if type(api[key]) is not int or not lo<=api[key]<=hi:raise ValueError(f'Invalid API {key}')
    if (not api['concurrency'] or len(api['concurrency'])!=len(set(api['concurrency'])) or
        any(type(c) is not int or not 1<=c<=min(16,api['requests_per_condition']) for c in api['concurrency'])):
        raise ValueError('API concurrency must be distinct integers from 1 through min(16, request count)')
    target=api['warm_p95_target_ms']
    if type(target) not in {int,float} or not math.isfinite(target) or target<=0:raise ValueError('Invalid predeclared latency target')
    return config,source_path,source,serving_path,serving,root/run_name


def _utc(value):
    result=datetime.fromisoformat(value.replace('Z','+00:00'))
    if result.tzinfo is None or result.utcoffset()!=timedelta(0):raise ValueError('Use explicit UTC timestamps')
    return result


def _files(roots,excluded):
    files=set()
    for root in roots:
        if root.is_file():files.add(root.resolve());continue
        if root.is_dir():
            files.update(p.resolve() for p in root.rglob('*') if p.is_file() and not any(p.resolve().is_relative_to(e) for e in excluded))
    return files


def fingerprints(files):
    return {str(p):{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in sorted(files)}


def protected_roots(source_path,serving_path):
    result=set();seen=set()
    def visit(path):
        if path in seen:return
        seen.add(path);c=load_config(path);result.add(path)
        for k in ['raw','processed','reports','artifacts']:
            if k in c['storage']:result.add(storage_path(path,c,k))
        for other in c.get('experiment',{}).get('protected_configs',[]):visit((path.parent/other).resolve())
    visit(source_path);visit(serving_path)
    return result


def hardware(directory):
    def meminfo():
        path=Path('/proc/meminfo')
        if not path.exists():return {}
        return {k:int(v.split()[0])*1024 for k,v in (line.split(':',1) for line in path.read_text().splitlines()) if k in {'MemTotal','MemAvailable'}}
    cpu=Path('/proc/cpuinfo');model=next((s.split(':',1)[1].strip() for s in cpu.read_text().splitlines() if s.startswith('model name')),None) if cpu.exists() else platform.processor()
    return {'platform':platform.platform(),'python':platform.python_version(),'cpu_model':model,'logical_cpus':os.cpu_count(),
            'allowed_cpus':len(os.sched_getaffinity(0)) if hasattr(os,'sched_getaffinity') else None,
            'memory':meminfo(),'output_filesystem_free_bytes':shutil.disk_usage(directory).free,
            'versions':{p:version(p) for p in ['streamcast-capstone','duckdb','numpy','lightgbm','scipy','fastapi','uvicorn','httpx']}}


def write_pipeline_config(path,source,source_path,months,split):
    config={k:deepcopy(source[k]) for k in ['data','sources','zones','features']}
    if 'project' in source:config['project']=deepcopy(source['project'])
    config['data']['months']=months
    config['splits']=deepcopy(split)
    config['storage']={'raw':str(storage_path(source_path,source,'raw')),
                       **{k:str(path.parent/k) for k in ['processed','reports','artifacts']}}
    lines=[]
    for table,values in config.items():
        lines.append(f'[{table}]')
        for key,value in values.items():
            if not re.fullmatch(r'[A-Za-z0-9_]+',key) or isinstance(value,dict) or value is None:raise ValueError('Unsupported benchmark TOML value')
            lines.append(f'{key} = {json.dumps(value,ensure_ascii=False,allow_nan=False)}')
        lines.append('')
    path.write_text('\n'.join(lines))
    return config


def _job_files(job,directory):
    directory.mkdir(parents=True,exist_ok=False)
    job={**job,'result_file':str(directory/'result.json')}
    write_json(directory/'job.json',job)
    return job


def _launch(job,directory):
    log=(directory/'worker.log').open('wb')
    try:
        process=subprocess.Popen([sys.executable,'-m','streamcast.benchmark_worker','--job',str(directory/'job.json')],
                                 stdout=log,stderr=subprocess.STDOUT,start_new_session=True,
                                 env=dict(os.environ,MPLCONFIGDIR=str(directory/'matplotlib-cache')))
    except BaseException:log.close();raise
    return process,log


def _stop(process,stop_file=None):
    if process.poll() is not None:return
    if stop_file is not None:stop_file.touch()
    else:process.terminate()
    try:process.wait(timeout=10)
    except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)


def measure_stage(job,directory,timeout):
    job=_job_files(job,directory);started=time.perf_counter();process,log=_launch(job,directory)
    timed_out=False
    try:
        try:process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:timed_out=True;_stop(process)
    finally:
        if process.poll() is None:_stop(process)
        log.close()
    path=Path(job['result_file'])
    result=json.loads(path.read_text()) if path.is_file() else {'stage':job['stage'],'status':'failed','error':'Worker exited without a result'}
    result.update(process_elapsed_seconds=time.perf_counter()-started,returncode=process.returncode,timed_out=timed_out)
    if timed_out or process.returncode!=0:result['status']='failed'
    write_json(directory/'measurement.json',result)
    return result


def http_request(port,route,body,timeout,expected=None):
    started=time.perf_counter();connection=http.client.HTTPConnection('127.0.0.1',port,timeout=timeout)
    try:
        payload=None if body is None else json.dumps(body)
        connection.request('GET' if body is None else 'POST',route,payload,{'Content-Type':'application/json'})
        response=connection.getresponse();data=json.loads(response.read());elapsed=(time.perf_counter()-started)*1000
        error=None
        if response.status!=200:error=f'HTTP {response.status}'
        elif expected is not None:
            f=data['forecast'] if route=='/replay/snapshot' else data
            if (_utc(f['forecast_start'])!=_utc(expected['forecast_start']) or
                _utc(f['latest_observation_hour_used'])!=_utc(expected['latest_observation_hour_used']) or f['model_id']!=expected['model_id']):
                error='Forecast identity/cutoff differs'
            rows={p['zone_id']:p['predicted_pickups'] for p in f['predictions']}
            wanted={p['zone_id']:p['predicted_pickups'] for p in expected['predictions']}
            if len(rows)!=len(f['predictions']) or set(rows)!=set(wanted) or any(not math.isfinite(v) or v<0 or abs(v-wanted[z])>1e-10 for z,v in rows.items()):
                error='Forecast values/cohort differ from reconciled replay'
            if route=='/replay/snapshot' and (data['status']!='complete' or data['pending_events']!=0 or any(_utc(p['hour'])>=_utc(f['forecast_start']) for p in data['history']['points'])):
                error='Snapshot clock/history violates completed replay boundary'
        return {'elapsed_ms':elapsed,'http_status':response.status,'success':error is None,'error':error}
    except (OSError,http.client.HTTPException,ValueError,KeyError,TypeError) as exc:
        return {'elapsed_ms':(time.perf_counter()-started)*1000,'http_status':None,'success':False,'error':f'{type(exc).__name__}: {exc}'}
    finally:connection.close()


def measure_api(base,directory,settings,mode,route,expected):
    job=_job_files({**base,'stage':'api_server','mode':mode,'connection_file':str(directory/'connection.json'),'stop_file':str(directory/'stop')},directory)
    started=time.perf_counter();process,log=_launch(job,directory);requests=[];bursts=[]
    result={'mode':mode,'route':route,'status':'failed'}
    try:
        deadline=started+settings['startup_timeout_seconds'];connection=None
        while time.perf_counter()<deadline and process.poll() is None:
            if Path(job['connection_file']).exists():
                connection=json.loads(Path(job['connection_file']).read_text())
                ready=http_request(connection['port'],'/ready',None,min(1,settings['request_timeout_seconds']))
                if ready['success']:break
            time.sleep(.05)
        else:raise ValueError('Owned API worker did not become ready within the startup deadline')
        result['startup_seconds']=time.perf_counter()-started
        port=connection['port'];body={'forecast_hour':expected['forecast_start']} if route=='/predict' else {'zone_id':expected['predictions'][0]['zone_id'],'hours':72,'k':min(5,len(expected['predictions']))}
        def sample(phase,concurrency,index):
            return {**http_request(port,route,body,settings['request_timeout_seconds'],expected),
                    'phase':phase,'concurrency':concurrency,'request':index}
        requests.append(sample('first_request',1,0))
        if not requests[-1]['success']:raise ValueError('First API request failed; load measurement stopped')
        for i in range(settings['warmup_requests']):
            requests.append(sample('warmup',1,i))
            if not requests[-1]['success']:raise ValueError('API warmup failed; load measurement stopped')
        for concurrency in settings['concurrency']:
            burst_start=time.perf_counter()
            with ThreadPoolExecutor(max_workers=concurrency) as pool:
                batch=list(pool.map(lambda i:sample('warm',concurrency,i),range(settings['requests_per_condition'])))
            duration=time.perf_counter()-burst_start;requests.extend(batch)
            successes=sum(r['success'] for r in batch)
            bursts.append({'concurrency':concurrency,'requests':len(batch),'successes':successes,'wall_seconds':duration,'successful_requests_per_second':successes/duration})
        result['status']='complete' if all(r['success'] for r in requests) else 'failed'
    except (OSError,ValueError) as exc:result['error']=str(exc)
    finally:
        _stop(process,Path(job['stop_file']));log.close()
        path=Path(job['result_file'])
        worker=json.loads(path.read_text()) if path.is_file() else {'status':'failed','error':'API worker did not emit a resource measurement'}
        result.update(worker=worker,requests=requests,bursts=bursts,returncode=process.returncode)
        if worker['status']!='complete' or process.returncode!=0:result['status']='failed'
        write_json(directory/'measurement.json',result)
    return result


def _csv(path,rows,fields):
    with path.open('w',newline='') as handle:
        writer=csv.DictWriter(handle,fieldnames=fields,extrasaction='ignore');writer.writeheader();writer.writerows(rows)


def render_report(report,directory):
    stages=report['stages'];apis=report['api'];stage_rows=[];latency=[];requests=[]
    for s in stages:
        stage_rows.append({k:s.get(k) for k in ['workload','repetition','stage','status','elapsed_seconds','process_elapsed_seconds','peak_rss_bytes','cpu_user_seconds','cpu_system_seconds','output_bytes']})
    _csv(directory/'stages.csv',stage_rows,list(stage_rows[0]) if stage_rows else ['stage','status'])
    for a in apis:
        for r in a['requests']:requests.append({'mode':a['mode'],'route':a['route'],'repetition':a['repetition'],**r})
    _csv(directory/'api-requests.csv',requests,['mode','route','repetition','phase','concurrency','request','elapsed_ms','http_status','success','error'])
    for mode,route in sorted({(a['mode'],a['route']) for a in apis}):
        subset=[a for a in apis if a['mode']==mode and a['route']==route]
        cold=[a['startup_seconds'] for a in subset if 'startup_seconds' in a]
        for phase,concurrency in [('first_request',1),*[('warm',c) for c in report['protocol']['api']['concurrency']]]:
            rows=[r for a in subset for r in a['requests'] if r['phase']==phase and r['concurrency']==concurrency]
            stats=summary([r['elapsed_ms'] for r in rows if r['success']]);target=report['protocol']['api']['warm_p95_target_ms'] if phase=='warm' and concurrency==1 else None
            latency.append({'mode':mode,'route':route,'phase':phase,'concurrency':concurrency,'failures':sum(not r['success'] for r in rows),
                            **stats,'warm_p95_target_ms':target,'target_met':stats['p95']<=target if target is not None and stats['p95'] is not None and not any(not r['success'] for r in rows) else None,
                            'startup_seconds':summary(cold)})
    report['latency_summary']=latency
    _csv(directory/'api-latency.csv',latency,['mode','route','phase','concurrency','n','failures','min','p50','p95','max','warm_p95_target_ms','target_met'])
    groups=[]
    for workload,stage in sorted({(s['workload'],s['stage']) for s in stages},key=lambda pair:(pair[0],(*STAGES,'replay').index(pair[1]))):
        passed=[s for s in stages if s['workload']==workload and s['stage']==stage and s['status']=='complete']
        groups.append({'workload':workload,'stage':stage,'elapsed_seconds':summary([s['elapsed_seconds'] for s in passed]),
                       'peak_rss_bytes':summary([s['peak_rss_bytes'] for s in passed if s.get('peak_rss_bytes') is not None])})
    report['stage_summary']=groups
    def fmt(n):return 'unavailable' if n is None else f'{n:.3f}'
    lines=['# StreamCast Step 7A benchmark report','',f"Status: **{report['status']}**. Generated {report['finished_at_utc']}.",'',
           '## Protocol and preservation','',f"Run: `{directory.name}`. Protocol SHA-256: `{report['protocol_sha256']}`.",
           f"Protected input/model/result files: {report.get('preservation',{}).get('files_checked','unavailable')}; unchanged: {report.get('preservation',{}).get('unchanged','unavailable')}.",
           '', 'No model fitting, selection or accuracy scoring is performed. API correctness compares the existing frozen forecast with reconciled replay output.',
           'All generated preparation data, replay state, logs and measurements are confined to this new benchmark directory. Existing inputs are read-only.',
           '', '## Machine','',f"CPU: {report['hardware']['cpu_model']}; allowed CPUs: {report['hardware']['allowed_cpus']}; Python {report['hardware']['python']}.",
           f"Platform: {report['hardware']['platform']}. Memory bytes: `{report['hardware']['memory']}`.",
           '', '## Input workloads','', '| Workload / repeat | Raw trip rows | Input bytes incl. lookup | Retained pickups | Hourly rows |', '| --- | ---: | ---: | ---: | ---: |']
    for s in stages:
        if s['stage']=='source_verification' and s['status']=='complete':
            prep=next((p for p in stages if p['stage']=='preprocess' and p['workload']==s['workload'] and p['repetition']==s['repetition']),{})
            details=prep.get('details',{})
            lines.append(f"| {s['workload']} / {s['repetition']} | {s['details']['raw_rows']} | {s['details']['input_bytes']} | {details.get('retained_rows','unavailable')} | {details.get('hourly_rows','unavailable')} |")
    lines += ['', '## Pipeline measurements','', '| Workload | Stage | Repeats | Median seconds | p95 seconds | Max worker RSS MiB |', '| --- | --- | ---: | ---: | ---: | ---: |']
    for g in groups:
        rss=g['peak_rss_bytes']['max'];t=g['elapsed_seconds']
        lines.append(f"| {g['workload']} | {g['stage']} | {t['n']} | {fmt(t['p50'])} | {fmt(t['p95'])} | {fmt(rss/1048576 if rss is not None else None)} |")
    lines += ['', 'Source verification is an extra standalone audit. Preprocessing also verifies sources and combines timestamp/zone validation, aggregation, coverage checks, hashing and Parquet writes. These are composite stage timings, not disjoint internal algorithm timings.',
              'Each stage runs in a fresh worker. RSS is the full process high-water mark, including Python imports and native DuckDB/LightGBM allocations; it is not incremental allocation or a sum across stages. `stages.csv` also records process wall time including interpreter/IPC overhead, CPU time and cumulative workspace output bytes after the stage.',
              'Prefix workload preparation uses the declared benchmark-only chronological fraction split and training-selected cohort. This does not replace the annual experiment boundaries/cohort. The API uses the unchanged annual model.',
              '', '## API latency','', '| Mode | Route | Phase | Concurrency | Successes | Failures | p50 ms | p95 ms | Target met |', '| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |']
    for r in latency:lines.append(f"| {r['mode']} | {r['route']} | {r['phase']} | {r['concurrency']} | {r['n']} | {r['failures']} | {fmt(r['p50'])} | {fmt(r['p95'])} | {r['target_met'] if r['target_met'] is not None else 'not assessed'} |")
    lines += ['', 'Fresh-server startup and server-only lifetime RSS:', '', '| Mode / route | Repeat | Startup seconds | Server RSS MiB | Status |','| --- | ---: | ---: | ---: | --- |']
    for a in apis:
        rss=a['worker'].get('peak_rss_bytes')
        lines.append(f"| {a['mode']} {a['route']} | {a['repetition']} | {fmt(a.get('startup_seconds'))} | {fmt(rss/1048576 if rss is not None else None)} | {a['status']} |")
    lines += ['', 'Latency uses actual loopback TCP HTTP on an owned ephemeral localhost port and a new connection per request. The timer includes connect, response transfer and JSON decoding; correctness checks follow the timer. Warmup requests are recorded but excluded from latency summaries. Raw success/failure samples and per-condition throughput are retained.',
              'First-request cold means a fresh application process after readiness checks, not a cold disk cache. Source fingerprinting and prior repetitions can warm the OS page cache; no caches are dropped. Concurrency conditions run sequentially in declared order. Server RSS excludes the load-generator process and cannot be attributed to an individual request.',
              f"The predeclared warmed p95 target at concurrency 1 is {report['protocol']['api']['warm_p95_target_ms']} ms for an interactive local dashboard. Target misses are performance findings, separate from execution/correctness failures.",
              '', '## Limits and next work','', 'Results describe this machine, workload, repetitions and cache conditions. Other applications were not stopped. Small samples are descriptive; no distributed scalability or production SLA is established. Expanding prefix workloads, broader recovery and independent reproduction remain separate Step 7 work. Missing/failed stages and preservation changes make the run failed; successful samples do not hide failures.']
    if report.get('error'):lines+=['',f"Execution error: `{report['error']}`"]
    write_json(directory/'report.json',report)
    (directory/'report.md').write_text('\n'.join(lines)+'\n')


def run_benchmark(config_path,run_name):
    config_path=Path(config_path).resolve();config,source_path,source,serving_path,serving,directory=protocol(config_path,run_name)
    directory.parent.mkdir(parents=True,exist_ok=True);directory.mkdir(exist_ok=False)
    started=utc_now();t0=time.perf_counter();roots=protected_roots(source_path,serving_path)
    code=set(Path(__file__).parent.glob('*.py'));code.update(Path(__file__).with_name('dashboard').glob('*'))
    excluded=[directory.parent.resolve()]
    before=fingerprints(_files(roots,excluded)|{config_path}|{p.resolve() for p in code if p.is_file()})
    plan={'schema_version':'benchmark-v1','started_at_utc':started,'protocol':config,'protocol_sha256':sha256(config_path),
          'hardware':hardware(directory),'inputs':before,'code_sha256':{p.name:sha256(p) for p in sorted(code) if p.is_file()},
          'preflight_seconds':time.perf_counter()-t0,
          'cache_policy':'fresh processes; OS cache uncontrolled and potentially warmed by fingerprinting; no cache eviction',
          'connection_policy':'new localhost TCP connection per HTTP request; no retries for measured requests',
          'measurement_order':'prefix workloads in declared order, repetitions in ascending order, stages in source/preprocess/split/features order; replay and API profiles last'}
    write_json(directory/'plan.json',plan)
    report={**plan,'status':'failed','stages':[],'api':[]}
    base={'serving_config':str(serving_path),'replay':config['replay']}
    try:
        for count in config['benchmark']['month_counts']:
            for repetition in range(1,config['benchmark']['repetitions']+1):
                workspace=directory/f'pipeline-{count:02d}m-r{repetition}';workspace.mkdir()
                cp=workspace/'pipeline.toml';write_pipeline_config(cp,source,source_path,sorted(source['data']['months'])[:count],config['split'])
                for stage in STAGES:
                    print(f'Benchmark {count} month(s), repetition {repetition}: {stage}',flush=True)
                    result=measure_stage({**base,'stage':stage,'pipeline_config':str(cp)},workspace/stage,config['benchmark']['stage_timeout_seconds'])
                    result.update(workload=f'{count} month(s)',repetition=repetition,
                                  output_bytes=sum(p.stat().st_size for k in ['processed','reports'] for p in (workspace/k).rglob('*') if p.is_file()))
                    report['stages'].append(result)
                    if result['status']!='complete':raise ValueError(f'{stage} worker failed; see its measurement/log')
        for repetition in range(1,config['benchmark']['repetitions']+1):
            workspace=directory/f'replay-r{repetition}';workspace.mkdir()
            print(f'Benchmark replay, repetition {repetition}',flush=True)
            result=measure_stage({**base,'stage':'replay','workspace':str(workspace)},workspace/'measurement',config['benchmark']['stage_timeout_seconds'])
            result.update(workload='configured replay interval',repetition=repetition,
                          output_bytes=sum(p.stat().st_size for p in (workspace/'replay').rglob('*') if p.is_file()))
            report['stages'].append(result)
            if result['status']!='complete' or not result['details']['counts_match']:raise ValueError('Replay benchmark failed reconciliation')
            if config['api']['enabled']:
                expected=result['details']['forecast']
                for mode,route in [('exploration','/predict'),('replay','/predict'),('replay','/replay/snapshot')]:
                    print(f'Benchmark API {mode} {route}, repetition {repetition}',flush=True)
                    measured=measure_api({**base,'workspace':str(workspace)},workspace/f"api-{mode}-{route.rsplit('/',1)[-1]}",config['api'],mode,route,expected)
                    measured['repetition']=repetition;report['api'].append(measured)
                    if measured['status']!='complete':raise ValueError('API measurement failed readiness or response correctness')
        report['status']='complete'
    except (Exception,KeyboardInterrupt) as exc:
        report['error']=f'{type(exc).__name__}: {exc}'
    finally:
        try:
            after=fingerprints(_files(roots,excluded)|{config_path}|{p.resolve() for p in code if p.is_file()})
            changed=[p for p in set(before)|set(after) if before.get(p)!=after.get(p)]
            report['preservation']={'files_checked':len(before),'unchanged':not changed,'changed_paths':sorted(changed)}
            if changed:report.update(status='failed',error='Protected inputs/model/results or benchmark code changed during measurement')
        except Exception as exc:report.update(status='failed',error=f'Preservation verification failed: {exc}')
        report['finished_at_utc']=utc_now();report['directory']=str(directory)
        render_report(report,directory)
    return report


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,default=Path('configs/benchmark-step7a-v1.toml'))
    parser.add_argument('--run-name',required=True,help='New isolated output directory; existing runs are never overwritten.')
    args=parser.parse_args(argv)
    try:
        report=run_benchmark(args.config,args.run_name)
        print(f"Benchmark {report['status']}: {report['directory']}/report.md")
        return 0 if report['status']=='complete' else 2
    except (OSError,ValueError,KeyError) as exc:parser.exit(2,f'Benchmark failed before measurement: {exc}\n')


if __name__=='__main__':
    raise SystemExit(main())
