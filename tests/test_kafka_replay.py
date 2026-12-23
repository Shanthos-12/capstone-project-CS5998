"""Synthetic sources and in-memory transport deliveries; no broker claims."""

import json
from datetime import timedelta
import sqlite3

import pytest

from streamcast.kafka_replay import Inbox, KafkaReplay, contract_for, encoded, envelopes
from streamcast.prediction import PredictionError
from test_trip_replay import fixture_project, runner


def setup(tmp_path):
    project = fixture_project(tmp_path)
    raw = runner(project, name='source')
    inbox = Inbox(tmp_path/'inbox.sqlite3', contract_for(raw), 'synthetic-topic')
    config, predictor, start = project
    target = KafkaReplay(config, start.isoformat(), (start+timedelta(hours=3)).isoformat(),
                         'kafka-target', 2, predictor=predictor, artifact_root=tmp_path/'replays').attach(inbox)
    return raw, inbox, target


def deliver(inbox, message, offset):
    return inbox.apply(encoded(message), topic=inbox.topic, partition=0, offset=offset, key=inbox.stream.encode())


def test_synthetic_transport_restart_matches_direct_and_preserves_identical_rows(tmp_path):
    raw, inbox, target = setup(tmp_path)
    before = target.run(prepare_only=True)['forecasts']
    items = list(envelopes(raw))
    deliver(inbox, items[0], 0)
    inbox.close()
    inbox = Inbox(tmp_path/'inbox.sqlite3', contract_for(raw), 'synthetic-topic')
    target.inbox = inbox
    assert not deliver(inbox, items[0], 0)  # crash after DB commit, before Kafka acknowledgement
    assert not deliver(inbox, items[0], 1)  # producer restart resends prefix at a new offset
    for offset, message in enumerate(items[1:], 2):
        deliver(inbox, message, offset)
    result = target.run()
    baseline = raw.run()
    assert result['hours'] == baseline['hours']
    assert result['forecasts'] == baseline['forecasts']
    assert result['forecasts'][:1] == before
    assert result['events_committed'] == 7  # 5 then 2 then covered zero hour
    assert result['hours'][-1]['event_count'] == 0
    inbox.close()


def test_unsealed_hour_never_publishes_or_becomes_zero(tmp_path):
    raw, inbox, target = setup(tmp_path)
    target.run(prepare_only=True)
    deliver(inbox, next(envelopes(raw)), 0)
    with pytest.raises(PredictionError, match='incomplete'):
        target.run()
    with sqlite3.connect(target.directory/'state.sqlite3') as db:
        assert db.execute('SELECT COUNT(*) FROM published').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM forecasts').fetchone()[0] == 1
    inbox.close()


@pytest.mark.parametrize('change', ['sequence', 'hour', 'zone', 'time', 'duplicate_row', 'kind'])
def test_malformed_delivery_rolls_back(tmp_path, change):
    raw, inbox, target = setup(tmp_path)
    message = json.loads(encoded(next(envelopes(raw))))
    if change == 'sequence': message['seq'] += 1
    if change == 'hour': message['hour'] = raw.end.isoformat()
    if change == 'zone': message['rows'][0][2] = 999
    if change == 'time': message['rows'][0][0] = '2030-01-01 00:00:00'
    if change == 'duplicate_row': message['rows'][1] = message['rows'][0]
    if change == 'kind': message['kind'] = 'unexpected'
    with pytest.raises((ValueError, sqlite3.IntegrityError)):
        deliver(inbox, message, 0)
    assert inbox.db.execute('SELECT COUNT(*) FROM events').fetchone()[0] == 0
    assert inbox.db.execute('SELECT offset FROM progress').fetchone()[0] == -1
    inbox.close()


def test_end_marker_requires_all_events_and_matching_digest(tmp_path):
    raw, inbox, _ = setup(tmp_path)
    items = list(envelopes(raw))
    marker = next(m for m in items if m['kind'] == 'hour_end')
    marker['seq'] = 0
    with pytest.raises(ValueError, match='count/digest'):
        deliver(inbox, marker, 0)
    assert inbox.db.execute('SELECT COUNT(*) FROM sealed').fetchone()[0] == 0
    inbox.close()


def test_wrong_transport_and_changed_duplicate_refused(tmp_path):
    raw, inbox, _ = setup(tmp_path)
    message = json.loads(encoded(next(envelopes(raw))))
    with pytest.raises(ValueError, match='partition'):
        inbox.apply(encoded(message), topic=inbox.topic, partition=1, offset=0, key=inbox.stream.encode())
    with pytest.raises(ValueError, match='offset gap'):
        deliver(inbox, message, 1)
    deliver(inbox, message, 0)
    message['rows'][0][2] = 1 if message['rows'][0][2] == 2 else 2
    with pytest.raises(ValueError, match='Changed redelivery'):
        deliver(inbox, message, 0)
    inbox.close()
