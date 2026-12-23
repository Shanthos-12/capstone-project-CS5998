"""Optional single-partition Kafka transport for the preserved historical replay.

No client import, downloads or installation on ordinary API/model startup.
SQLite inbox commits precede Kafka commits; sequence identities make redelivery
safe without deduplicating equal-valued real trips. This is not distributed EOS.
"""

import argparse
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from streamcast.prediction import PredictionError, utc
from streamcast.trip_replay import TripReplay, transaction


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(encoded(value)).hexdigest()


def contract_for(runner):
    return {'schema': 'streamcast-kafka-v1', 'replay': runner.identity,
            'transport_code_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}


def envelopes(runner):
    """Deterministic resend from source; completion follows acknowledged batches."""
    stream = digest(contract_for(runner))
    seq = 0
    hour = runner.start
    while hour < runner.end:
        cursor = (None, None)
        hasher = hashlib.sha256()
        count = 0
        while True:
            runner.check_inputs()
            batch = runner._batch(hour, cursor)
            rows = batch[:runner.batch_size]
            if rows:
                for row in rows:
                    hasher.update(encoded(row) + b'\n')
                count += len(rows)
                yield {'stream': stream, 'seq': seq, 'hour': hour.isoformat(),
                       'kind': 'batch', 'rows': rows}
                seq += 1
                cursor = rows[-1][:2]
            if len(batch) <= runner.batch_size:
                break
        runner.check_inputs()
        yield {'stream': stream, 'seq': seq, 'hour': hour.isoformat(),
               'kind': 'hour_end', 'count': count, 'sha256': hasher.hexdigest()}
        seq += 1
        hour += timedelta(hours=1)


class Inbox:
    """One dedicated topic/partition, one SQLite writer; no timeout zero-fill."""

    def __init__(self, path, contract, topic):
        self.path = Path(path)
        self.contract, self.topic = contract, topic
        self.stream = digest(contract)
        self.start = utc(contract['replay']['start'])
        self.end = utc(contract['replay']['end'])
        self.zones = contract['replay']['zones']
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if self.path.is_symlink():
            raise ValueError('Inbox may not be a symlink')
        self.db = sqlite3.connect(self.path, isolation_level=None, timeout=2)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS identity(value TEXT);
            CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY,seq INTEGER,clock TEXT,offset INTEGER);
            CREATE TABLE IF NOT EXISTS messages(seq INTEGER PRIMARY KEY,hash TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events(hour TEXT,time TEXT,row_id INTEGER,zone INTEGER,
                PRIMARY KEY(hour,row_id));
            CREATE TABLE IF NOT EXISTS sealed(hour TEXT PRIMARY KEY,count INTEGER,hash TEXT);
        ''')
        identity = encoded({'contract': contract, 'topic': topic}).decode()
        saved = self.db.execute('SELECT value FROM identity').fetchall()
        if saved and saved != [(identity,)]:
            self.close()
            raise ValueError('Inbox stream/topic identity changed')
        if not saved:
            if any(self.db.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]
                   for t in ('progress', 'messages', 'events', 'sealed')):
                self.close()
                raise ValueError('Unidentified inbox has data')
            with transaction(self.db):
                self.db.execute('INSERT INTO identity VALUES (?)', [identity])
                self.db.execute('INSERT INTO progress VALUES (1,0,?,-1)', [self.start.isoformat()])

    def close(self):
        self.db.close()

    def apply(self, payload, *, topic, partition, offset, key):
        if len(payload) > 1_000_000:
            raise ValueError('Oversized envelope')
        message = json.loads(payload)
        if (topic != self.topic or partition != 0 or key != self.stream.encode()
                or message.get('stream') != self.stream or type(offset) is not int or offset < 0
                or type(message.get('seq')) is not int or message['seq'] < 0):
            raise ValueError('Wrong stream/topic/partition or malformed sequence')
        fingerprint = digest(message)
        with transaction(self.db):
            seq, clock, last_offset = self.db.execute('SELECT seq,clock,offset FROM progress').fetchone()
            saved = self.db.execute('SELECT hash FROM messages WHERE seq=?', [message['seq']]).fetchone()
            if offset <= last_offset:
                if saved != (fingerprint,):
                    raise ValueError('Changed redelivery')
                return False
            if offset != last_offset + 1:
                raise ValueError('Kafka offset gap: retain inbox and investigate topic retention')
            if saved:
                if saved != (fingerprint,):
                    raise ValueError('Sequence replay has changed payload')
                self.db.execute('UPDATE progress SET offset=?', [offset])
                return False
            if message['seq'] != seq or message.get('hour') != clock or utc(clock) >= self.end:
                raise ValueError('Missing, late or out-of-order envelope')
            if message.get('kind') == 'batch':
                rows = message.get('rows')
                if not isinstance(rows, list) or not 1 <= len(rows) <= self.contract['replay']['batch_size']:
                    raise ValueError('Invalid batch size')
                previous = self.db.execute('SELECT time,row_id FROM events WHERE hour=? ORDER BY time DESC,row_id DESC LIMIT 1', [clock]).fetchone()
                local = utc(clock).astimezone(ZoneInfo('America/New_York')).replace(tzinfo=None)
                for row in rows:
                    if (not isinstance(row, list) or len(row) != 3 or not isinstance(row[0], str)
                            or type(row[1]) is not int or row[1] < 0 or type(row[2]) is not int
                            or row[2] not in self.zones):
                        raise ValueError('Invalid event fields')
                    event_time = datetime.fromisoformat(row[0])
                    if event_time.tzinfo is not None or not local <= event_time < local + timedelta(hours=1):
                        raise ValueError('Event outside declared unambiguous local hour')
                    order = tuple(row[:2])
                    if previous is not None and order <= previous:
                        raise ValueError('Event order moved backwards')
                    self.db.execute('INSERT INTO events VALUES (?,?,?,?)', [clock, *row])
                    previous = order
            elif message.get('kind') == 'hour_end':
                hasher = hashlib.sha256()
                count = 0
                for row in self.db.execute('SELECT time,row_id,zone FROM events WHERE hour=? ORDER BY time,row_id', [clock]):
                    hasher.update(encoded(row) + b'\n')
                    count += 1
                if type(message.get('count')) is not int or message['count'] != count or message.get('sha256') != hasher.hexdigest():
                    raise ValueError('Hour-completion count/digest mismatch')
                self.db.execute('INSERT INTO sealed VALUES (?,?,?)', [clock, count, hasher.hexdigest()])
                self.db.execute('UPDATE progress SET clock=?', [(utc(clock)+timedelta(hours=1)).isoformat()])
            else:
                raise ValueError('Unknown envelope kind')
            self.db.execute('INSERT INTO messages VALUES (?,?)', [seq, fingerprint])
            self.db.execute('UPDATE progress SET seq=seq+1,offset=?', [offset])
        return True


class KafkaReplay(TripReplay):
    def attach(self, inbox):
        if inbox.contract != contract_for(self):
            raise ValueError('Inbox does not match replay source/model/code')
        self.inbox = inbox
        self.identity = {**self.identity, 'kafka_transport': {'stream': inbox.stream, 'topic': inbox.topic,
                                                          'inbox': str(inbox.path.resolve())}}
        return self

    def _batch(self, hour, cursor):
        with sqlite3.connect(self.inbox.path.as_uri()+'?mode=ro', uri=True) as db:
            return self._inbox_batch(db, hour, cursor)

    def _inbox_batch(self, db, hour, cursor):
        # No raw-trip fallback: forecasts use only committed replay history.
        if not db.execute('SELECT 1 FROM sealed WHERE hour=?', [hour.isoformat()]).fetchone():
            raise PredictionError('kafka_hour_pending', 'Kafka hour is incomplete; no actuals published.', 409)
        query = 'SELECT time,row_id,zone FROM events WHERE hour=?'
        params = [hour.isoformat()]
        if cursor[0] is not None:
            query += ' AND (time>? OR (time=? AND row_id>?))'
            params.extend([cursor[0], cursor[0], cursor[1]])
        return db.execute(query+' ORDER BY time,row_id LIMIT ?', params+[self.batch_size+1]).fetchall()


def clients():
    try:
        import confluent_kafka
    except ImportError as exc:
        raise RuntimeError('Optional Kafka client missing; follow the user-run setup guide') from exc
    return confluent_kafka


def verify_topic(client, topic):
    metadata = client.list_topics(timeout=10)
    entry = metadata.topics.get(topic)
    if entry is None or entry.error or set(entry.partitions) != {0}:
        raise ValueError('Create a dedicated single-partition topic before running transport')


def producer_run(runner, bootstrap, topic):
    kafka = clients()
    producer = kafka.Producer({'bootstrap.servers': bootstrap, 'enable.idempotence': True,
                              'acks': 'all', 'message.timeout.ms': 30000})
    verify_topic(producer, topic)
    for envelope in envelopes(runner):
        failures = []
        producer.produce(topic, key=envelope['stream'].encode(), value=encoded(envelope), partition=0,
                         on_delivery=lambda error, msg: failures.append(str(error)) if error else None)
        if producer.flush(35) or failures:
            raise RuntimeError(f'Kafka delivery failed; restart with unchanged source identity: {failures}')


def consume(inbox, bootstrap, group):
    kafka = clients()
    consumer = kafka.Consumer({'bootstrap.servers': bootstrap, 'group.id': group,
                               'enable.auto.commit': False, 'enable.auto.offset.store': False,
                               'auto.offset.reset': 'error'})
    try:
        verify_topic(consumer, inbox.topic)
        offset = inbox.db.execute('SELECT offset FROM progress').fetchone()[0] + 1
        consumer.assign([kafka.TopicPartition(inbox.topic, 0, offset)])
        while utc(inbox.db.execute('SELECT clock FROM progress').fetchone()[0]) < inbox.end:
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            inbox.apply(msg.value(), topic=msg.topic(), partition=msg.partition(), offset=msg.offset(), key=msg.key())
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare', 'produce', 'consume', 'advance', 'serve'])
    parser.add_argument('--config', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    parser.add_argument('--run-name', required=True)
    parser.add_argument('--topic', required=True)
    parser.add_argument('--bootstrap', default='localhost:9092')
    parser.add_argument('--batch-size', type=int, default=500)
    parser.add_argument('--port', type=int, default=8768)
    args = parser.parse_args()
    runner_class = TripReplay if args.action == 'produce' else KafkaReplay
    runner = runner_class(args.config, args.start, args.end, args.run_name, args.batch_size)
    # Separate namespace; no existing replay or scientific outputs are overwritten.
    runner.directory = runner.directory.parent.parent/'kafka-replay'/args.run_name
    if args.action == 'produce':
        producer_run(runner, args.bootstrap, args.topic)
        return
    inbox = Inbox(runner.directory/'inbox.sqlite3', contract_for(runner), args.topic)
    try:
        runner.attach(inbox)
        if args.action == 'consume':
            runner.run(prepare_only=True)
            consume(inbox, args.bootstrap, 'streamcast-'+inbox.stream[:20])
            return
        if args.action in ('prepare', 'advance'):
            print(json.dumps(runner.run(prepare_only=args.action == 'prepare'), indent=2))
        else:
            from streamcast.api import create_app
            from streamcast.replay_service import ReplayService
            import uvicorn
            app = create_app(args.config, replay_run=args.run_name,
                             replay_loader=lambda path, name, predictor: ReplayService(runner))
            uvicorn.run(app, host='127.0.0.1', port=args.port)
    finally:
        inbox.close()


if __name__ == '__main__':
    main()
