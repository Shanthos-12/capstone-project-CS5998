"""Opt-in real local Kafka acceptance; never downloads, trains or rescores.

Owns only its child processes, fresh run directory and caller-created topic.
Run with python -m streamcast.kafka_verification --help.
"""

import argparse
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

import httpx

from streamcast.ingestion import sha256, write_json, utc_now
from streamcast.kafka_replay import KafkaReplay, Inbox, contract_for, clients, encoded, envelopes, producer_run, verify_topic
from streamcast.trip_replay import TripReplay


def verify(config, name, topic, bootstrap, port):
    # Topics are caller-created because broker auto-creation is disabled.
    # Fail before preparing outputs or waiting for a producer delivery timeout.
    verify_topic(clients().Producer({'bootstrap.servers': bootstrap}), topic)
    config = Path(config).resolve()
    raw = TripReplay(config, '2025-12-01T12:00:00Z', '2025-12-01T14:00:00Z', name, 500)
    directory = raw.directory.parent.parent/'kafka-replay'/name
    if directory.exists():
        raise ValueError('Acceptance requires a fresh run name; preserve previous evidence')
    directory.mkdir(parents=True)
    reference = raw.directory.parent/'step6-integrated-v2/report.json'
    expected = json.loads(reference.read_text())
    contract = contract_for(raw)
    inbox = Inbox(directory/'inbox.sqlite3', contract, topic)
    replay = KafkaReplay(config, raw.start.isoformat(), raw.end.isoformat(), name, 500, predictor=raw.predictor)
    replay.directory = directory
    replay.attach(inbox)
    replay.run(prepare_only=True)
    inbox.close()
    base = [sys.executable, '-m', 'streamcast.kafka_replay']
    args = ['--config', str(config), '--start', raw.start.isoformat(), '--end', raw.end.isoformat(),
            '--run-name', name, '--topic', topic, '--bootstrap', bootstrap, '--port', str(port)]
    processes = []
    handles = []
    checks = {}

    def child(action, label):
        handle = (directory/f'{label}.log').open('w')
        handles.append(handle)
        proc = subprocess.Popen(base+[action]+args, stdout=handle, stderr=subprocess.STDOUT)
        processes.append(proc)
        return proc

    def get_ready(proc):
        deadline = time.monotonic()+40
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError('Owned API exited; see its log')
            try:
                if client.get('/ready').status_code == 200:
                    return
            except httpx.TransportError:
                pass
            time.sleep(.2)
        raise TimeoutError('Owned API readiness timeout')

    def snapshot():
        response = client.get('/replay')
        response.raise_for_status()
        return response.json()

    client = httpx.Client(base_url=f'http://127.0.0.1:{port}', timeout=20, trust_env=False)
    try:
        server = child('serve', 'server-initial')
        get_ready(server)
        initial = snapshot()
        write_json(directory/'api-initial.json', initial)
        assert initial['run_id'] == name
        assert initial['events_committed'] == 0 and initial['last_completed'] is None
        response = client.post('/replay/advance', json={'expected_revision': initial['revision']})
        assert response.status_code == 409 and response.json()['error']['code'] == 'kafka_hour_pending'
        checks['unsealed_hour_refused'] = True
        assert client.get('/dashboard').status_code == 200
        assert client.get('/zone-boundaries').status_code == 200

        kafka = clients()
        producer = kafka.Producer({'bootstrap.servers': bootstrap, 'enable.idempotence': True, 'acks': 'all'})
        errors = []
        for index, message in enumerate(envelopes(raw)):
            producer.produce(topic, partition=0, key=message['stream'].encode(), value=encoded(message),
                             on_delivery=lambda error, msg: errors.append(str(error)) if error else None)
            assert producer.flush(30) == 0 and not errors
            if index == 2:
                break
        consumer = child('consume', 'consumer-interrupted')
        deadline = time.monotonic()+40
        while time.monotonic() < deadline:
            if consumer.poll() is not None:
                raise RuntimeError('Consumer exited before interruption; see log')
            with sqlite3.connect(directory/'inbox.sqlite3') as db:
                offset = db.execute('SELECT offset FROM progress').fetchone()[0]
            if offset == 2:
                break
            time.sleep(.1)
        else:
            raise TimeoutError('Consumer did not persist prefix')
        consumer.kill()
        consumer.wait(timeout=10)
        checks['actual_consumer_sigkill_after_persisted_prefix'] = consumer.returncode < 0
        assert snapshot()['forecast'] == initial['forecast']
        consumer = child('consume', 'consumer-resumed')
        # A fresh producer instance resends the first three envelopes before continuing.
        producer_run(raw, bootstrap, topic)
        assert consumer.wait(timeout=60) == 0
        with sqlite3.connect(directory/'inbox.sqlite3') as db:
            count = db.execute('SELECT COUNT(*) FROM events').fetchone()[0]
            seq, clock, offset = db.execute('SELECT seq,clock,offset FROM progress').fetchone()
            sealed = db.execute('SELECT hour,count FROM sealed ORDER BY hour').fetchall()
        assert count == expected['events_committed'] == 5409
        assert len(sealed) == 2 and clock == raw.end.isoformat()
        assert offset+1 == seq+3  # three resent envelopes had no additional counting effect
        checks['producer_prefix_redelivery_no_double_count'] = True
        state = snapshot()
        assert state['forecast'] == initial['forecast']
        while state['status'] != 'complete':
            previous = state
            response = client.post('/replay/advance', json={'expected_revision': state['revision']})
            response.raise_for_status()
            state = response.json()
            if state['clock'] == previous['clock']:
                # The saved prediction is fixed; response revision metadata advances with batches.
                assert {k: v for k, v in state['forecast'].items() if k != 'replay_revision'} == {
                    k: v for k, v in previous['forecast'].items() if k != 'replay_revision'}
        write_json(directory/'api-complete.json', state)
        report = json.loads((directory/'report.json').read_text())
        assert report['hours'] == expected['hours']
        assert report['forecasts'] == expected['forecasts']
        checks['all_40_zone_hour_counts_match_offline_and_reference'] = True
        checks['all_40_forecasts_exactly_match_preserved_direct_replay'] = True
        checks['api_clock_and_prediction_consistency'] = True
        server.terminate()
        server.wait(timeout=15)
        server = child('serve', 'server-restarted')
        get_ready(server)
        assert snapshot() == state
        checks['actual_api_process_restart_identical_snapshot'] = True
        protected = {path: sha256(Path(path)) == identity['sha256'] for path, identity in raw.inputs.items()}
        assert all(protected.values())
        result = {'verified_at_utc': utc_now(), 'scope': 'two-hour historical local single-broker acceptance',
                  'topic': topic, 'bootstrap': bootstrap, 'client_version': kafka.__version__,
                  'broker_version': '4.4.0', 'run_directory': str(directory), 'contract': contract,
                  'reference_report': {'path': str(reference), 'sha256': sha256(reference)},
                  'events': count, 'logical_envelopes': seq, 'broker_records_consumed': offset+1,
                  'sealed_hours': sealed, 'counts_compared': 40, 'forecasts_compared': 40,
                  'checks': checks, 'protected_input_hashes_match': protected,
                  'limits': ['One local broker/partition; no distributed fault tolerance.',
                             'Broker receipt can precede simulation; only published replay history enters features.',
                             'No new model training, model selection or accuracy assessment.',
                             'This run does not test broker loss, topic recreation or retention expiry.']}
        write_json(directory/'acceptance.json', result)
        print(json.dumps({k: result[k] for k in ['run_directory', 'events', 'logical_envelopes',
                                              'broker_records_consumed', 'checks']}, indent=2))
        return result
    finally:
        client.close()
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
        for handle in handles:
            handle.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', default='configs/year2025-ablation-v1.toml')
    parser.add_argument('--run-name', required=True)
    parser.add_argument('--topic', required=True)
    parser.add_argument('--bootstrap', default='localhost:9092')
    parser.add_argument('--port', type=int, default=8768)
    args = parser.parse_args()
    verify(args.config, args.run_name, args.topic, args.bootstrap, args.port)


if __name__ == '__main__':
    main()
