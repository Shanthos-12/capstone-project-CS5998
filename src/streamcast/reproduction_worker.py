"""Run only inside the separate checkout and copied dependency environment."""

import argparse
from dataclasses import replace
import http.client
import importlib
import importlib.metadata
import json
import math
from pathlib import Path
import socket
import sys
from threading import Thread
import time
import traceback

from streamcast.ingestion import sha256, write_json


def require(condition, message):
    if not condition:
        raise ValueError(message)


def probe(job):
    from streamcast import reproduction as repro
    from streamcast import workflow as wf
    checkout, environment, control = [Path(job[k]).resolve() for k in ['checkout', 'environment', 'control']]
    if Path(sys.prefix).resolve() != environment or sys.prefix == sys.base_prefix:
        raise ValueError('Child is not using the separate virtual environment')
    if Path.cwd().resolve() != checkout:
        raise ValueError('Child is not running in the separate checkout')
    descriptor = json.loads((control / 'environment-image.json').read_text())
    if repro.immutable_files(Path(descriptor['site'])) != descriptor['files']:
        raise ValueError('Copied dependency image changed')
    current = sorted([d.metadata['Name'], d.version] for d in importlib.metadata.distributions())
    if current != sorted(descriptor['source_distributions']):
        raise ValueError('Copied environment dependency versions differ')
    snapshot = json.loads((control / 'checkout-snapshot.json').read_text())
    for name, expected in snapshot['files'].items():
        p = wf.safe_path(checkout, name)
        if expected is None:
            if p.exists():
                raise ValueError('Tracked deletion was not reproduced')
        else:
            repro.checked(p, expected)
    paths = {}
    for name in ['streamcast', 'duckdb', 'numpy', 'lightgbm', 'scipy', 'shapely', 'matplotlib', 'fastapi', 'pydantic', 'uvicorn', 'httpx']:
        module = importlib.import_module(name)
        path = Path(module.__file__).resolve()
        expected = checkout / 'src' if name == 'streamcast' else environment
        if not path.is_relative_to(expected):
            raise ValueError(f'{name} was imported from outside the copied checkout/environment')
        paths[name] = str(path)
    source_prefix = Path(json.loads((control / 'preflight.json').read_text())['environment']['source_prefix'])
    original_src = Path(json.loads((control / 'preflight.json').read_text())['project']) / 'src'
    for entry in sys.path:
        path = Path(entry or '.').resolve()
        if path.is_relative_to(source_prefix) or path.is_relative_to(original_src):
            raise ValueError('Original project/environment leaked into child sys.path')
    d, _ = repro.validate_relocation(control / 'relocation.json')
    predictor = repro.load_reproduction_predictor(Path(job['serving_config']), control / 'relocation.json')
    from streamcast.dashboard import load_boundaries
    geometry, _, _ = load_boundaries(Path(job['serving_config']), predictor)
    if any(not Path(p).is_relative_to(checkout) for p in predictor.bundle.files):
        raise ValueError('Reproduced model resolved a computational input outside checkout')
    maps = Path('/proc/self/maps')
    native = maps.read_text().splitlines() if maps.exists() else []
    if any(str(source_prefix) + '/' in line for line in native):
        raise ValueError('Original-environment native library leaked into the child process')
    return {'prefix': sys.prefix, 'base_prefix': sys.base_prefix, 'executable': sys.executable,
            'cwd': str(checkout), 'imports': paths, 'versions': current,
            'bundle_path_mapping_verified': True, 'relocated_freeze_sha256': d['relocated_freeze_sha256'],
            'original_freeze_sha256': d['original_freeze_sha256'], 'sys_path': sys.path,
            'frozen_model_ready': predictor.bundle.model_id, 'local_zone_geometries': len(geometry['features']),
            'saved_assessment_verified_without_scoring': True,
            'original_environment_native_library_leak': False if native else 'not available on this OS',
            'copied_environment_native_mappings': [line.split(maxsplit=5)[-1] for line in native if str(environment) + '/' in line]}


def fetch(port, route, body=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
    try:
        connection.request('GET' if body is None else 'POST', route, json.dumps(body) if body is not None else None,
                           {'Content-Type': 'application/json'})
        response = connection.getresponse()
        raw = response.read()
        data = json.loads(raw) if 'application/json' in response.getheader('Content-Type', '') else raw.decode()
        return response.status, data
    finally:
        connection.close()


def smoke(job):
    import uvicorn
    from streamcast.api import create_app
    from streamcast.annual_prediction import AnnualHistory
    from streamcast.prediction import utc, signature
    from streamcast import reproduction as repro
    from streamcast import workflow as wf
    checkout, control = Path(job['checkout']), Path(job['control'])
    root, _, manifests = repro.read_new_workflow(checkout, 'step7d-reproduced')
    forecast_file = wf.verify_manifest(root, manifests['forecasts']) / 'reports/forecasts.json'
    forecasts = json.loads(forecast_file.read_text())['forecasts']
    private_history = wf.verify_manifest(root, manifests['split']) / 'processed/modeling-hourly.parquet'
    def loader(path):
        predictor = repro.load_reproduction_predictor(path, control / 'relocation.json')
        if sha256(private_history) != sha256(predictor.history.path):
            raise ValueError('Reproduced API history differs from frozen data')
        h = predictor.history
        predictor.history = AnnualHistory(private_history, h.start, h.end, h.zone_names, unavailable=h.unavailable)
        predictor.bundle = replace(predictor.bundle, files={**predictor.bundle.files, str(private_history): signature(private_history)})
        return predictor
    app = create_app(Path(job['serving_config']), loader=loader)
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', log_level='warning', access_log=False))
    checks, responses = [], {}
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0)); sock.listen(128)
        port = sock.getsockname()[1]
        thread = Thread(target=server.run, kwargs={'sockets': [sock]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline and thread.is_alive():
                try:
                    status, ready = fetch(port, '/ready')
                    if status == 200 and ready['ready']:
                        break
                except OSError:
                    pass
                time.sleep(.1)
            else:
                raise ValueError('Separate-checkout API failed readiness')
            def request(route, body=None):
                status, value = fetch(port, route, body)
                checks.append({'route': route, 'http_status': status})
                if status != 200:
                    raise ValueError(f'Reproduced API failed {route}: HTTP {status}')
                responses[f'{route}-{len(checks)}'] = value
                return value
            require(request('/health')['status'] == 'ok', 'Health response differs')
            require(request('/ready')['ready'], 'API is not ready')
            model = request('/model')
            require(model['model_id'] == forecasts[0]['model_id'], 'API model identity differs')
            zones = request('/zones')['zones']
            require(len(zones) == len(forecasts[0]['predictions']), 'API cohort differs')
            require('StreamCast' in request('/dashboard'), 'Dashboard HTML is unavailable')
            require(isinstance(request('/dashboard-assets/app.mjs'), str), 'Dashboard script is unavailable')
            geometry = request('/zone-boundaries')
            require(len(geometry['features']) == len(zones), 'Dashboard geometry cohort differs')
            matched = 0
            for expected in forecasts:
                hour = utc(expected['forecast_start']).isoformat()
                actual = request('/predict', {'forecast_hour': hour})
                require(utc(actual['forecast_start']) == utc(expected['forecast_start']), 'API forecast hour differs')
                require(utc(actual['latest_observation_hour_used']) == utc(expected['latest_observation_hour_used']), 'API observation cutoff differs')
                require(actual['model_id'] == expected['model_id'], 'API forecast model differs')
                wanted = {r['zone_id']: r['predicted_pickups'] for r in expected['predictions']}
                found = {r['zone_id']: r['predicted_pickups'] for r in actual['predictions']}
                require(set(wanted) == set(found) and len(found) == len(actual['predictions']), 'API prediction zone set differs')
                require(all(math.isfinite(v) and v >= 0 and abs(v - wanted[z]) <= 1e-10 for z, v in found.items()), 'API predictions differ from rebuilt forecasts')
                matched += len(found)
            hour = utc(forecasts[0]['forecast_start']).isoformat()
            first_zone = zones[0]['zone_id']
            hotspots = request('/hotspots', {'forecast_hour': hour, 'k': 5})
            wanted_rank = sorted(forecasts[0]['predictions'], key=lambda r: (-r['predicted_pickups'], r['zone_id']))[:5]
            require([r['zone_id'] for r in hotspots['hotspots']] == [r['zone_id'] for r in wanted_rank], 'API hotspot order differs')
            history = request('/history', {'forecast_hour': hour, 'zone_id': first_zone, 'hours': 3})
            require(len(history['points']) == 3 and all(utc(p['hour']) < utc(hour) for p in history['points']), 'API historical cutoff differs')
            evaluation = request('/evaluation')
            require(evaluation['selection_changed_after_test'] is False and evaluation['refit'] is False, 'Saved evaluation selection/refit policy differs')
            write_json(control / 'api-responses.json', responses)
            return {'checks': checks, 'zone_forecasts_matched': matched, 'read_only_saved_evaluation_available': True,
                    'history_used': str(private_history), 'scope': 'real owned loopback HTTP, dashboard/static/geometry delivery and forecast/history/saved-evaluation contracts; no browser interaction or new scoring'}
        finally:
            server.should_exit = True
            thread.join(timeout=15)
            if thread.is_alive():
                raise ValueError('Owned reproduction API did not shut down')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--job', type=Path, required=True)
    args = parser.parse_args()
    job = json.loads(args.job.read_text())
    from streamcast.benchmark import no_symlink
    control = Path(job['control']).resolve()
    no_symlink(control)
    origin = Path(json.loads((control / 'preflight.json').read_text())['project']).resolve()
    if (not control.is_relative_to(origin / 'artifacts/reproductions')
        or not args.job.resolve().is_relative_to(control)
        or Path(job['checkout']).resolve() != control / 'checkout'
        or Path(job['environment']).resolve() != control / 'environment'
        or Path(sys.prefix).resolve() != control / 'environment'):
        parser.error('Reproduction job must use its own isolated output directory/environment')
    result = {'status': 'failed', 'action': job['action']}
    try:
        result['environment_probe'] = probe(job)
        if job['action'] == 'probe':
            pass
        elif job['action'] == 'workflow':
            from streamcast import workflow as wf
            report = wf.run(Path(job['workflow_config']), 'step7d-reproduced')
            if report['status'] != 'complete':
                raise ValueError(f"Fresh workflow failed: {report['error']}")
            if report['reused_stages']:
                raise ValueError('Fresh checkout reused an existing computational stage')
            result['workflow_report'] = report
        elif job['action'] == 'smoke':
            result['http'] = smoke(job)
        else:
            raise ValueError('Unknown reproduction action')
        result['status'] = 'complete'
    except BaseException as exc:
        result['error'] = f'{type(exc).__name__}: {exc}'
        traceback.print_exc()
    finally:
        write_json(args.job.parent / 'result.json', result)
    return 0 if result['status'] == 'complete' else 2


if __name__ == '__main__':
    raise SystemExit(main())
