"""Records: writing and reading them over HTTP, and with Kafka clients."""

import base64
import concurrent.futures
import threading
import time
from typing import Any

import kafka
import pytest

from tests.contract import users

BAD = (400, 'INVALID_REQUEST')


@pytest.fixture
def topic(alice: users.User) -> str:
    """A topic of Alice with one partition."""
    name = f'{alice.namespace}.readings'
    alice.put(f'/topics/{name}')
    return name


def _text(data: bytes) -> str:
    return base64.b64encode(data).decode()


def test_record_comes_back_as_it_was_written(
    alice: users.User, topic: str
) -> None:
    now = int(time.time() * 1000)
    key = {'type': 'string', 'data': 'lab-3'}
    headers = [{'name': 'unit', 'value': _text(b'C')}]
    sent = users.record({'t': 21.5}, key=key, headers=headers, timestamp=now)
    written = alice.post(f'/topics/{topic}/records', {'records': [sent]})
    assert written == (200, {'offsets': [{'partition': 0, 'offset': 0}]})
    assert alice.read(topic) == {
        'records': [
            {
                'offset': 0,
                'timestamp': now,
                'key': key,
                'value': {'type': 'json', 'data': {'t': 21.5}},
                'headers': headers,
            }
        ],
        'next_offset': 1,
    }


@pytest.mark.parametrize(
    ('written', 'value_format', 'read'),
    [
        (b'{"t": 1}', 'json', {'type': 'json', 'data': {'t': 1}}),
        (b'{"t": 1}', 'string', {'type': 'string', 'data': '{"t": 1}'}),
        (b'{"t": 1}', 'binary', {'type': 'binary', 'data': _text(b'{"t": 1}')}),
        # A value that does not fit comes back as text, or else as base64.
        (b'hello', 'json', {'type': 'string', 'data': 'hello'}),
        (b'null', 'json', {'type': 'json', 'data': None}),
        (b'NaN', 'json', {'type': 'string', 'data': 'NaN'}),
        (b'"\\ud800"', 'json', {'type': 'string', 'data': '"\\ud800"'}),
        (b'\xff', 'json', {'type': 'binary', 'data': _text(b'\xff')}),
        (b'\xff', 'string', {'type': 'binary', 'data': _text(b'\xff')}),
        (None, 'json', None),
    ],
)
def test_format_of_a_value(
    alice: users.User,
    topic: str,
    producer: kafka.KafkaProducer,
    written: bytes | None,
    value_format: str,
    read: Any,
) -> None:
    producer.send(topic, written, key=b'k').get(30)
    reply = alice.read(topic, value_format=value_format)
    assert reply['records'][0]['value'] == read


def test_key_is_always_text_or_bytes(
    alice: users.User, topic: str, producer: kafka.KafkaProducer
) -> None:
    for key in (b'1.10', b'\xff', None):
        producer.send(topic, b'1', key=key).get(30)
    assert [r['key'] for r in alice.read(topic)['records']] == [
        {'type': 'string', 'data': '1.10'},
        {'type': 'binary', 'data': _text(b'\xff')},
        None,
    ]


def test_kafka_clients_and_http_choose_the_same_partition(
    alice: users.User, producer: kafka.KafkaProducer
) -> None:
    topic = f'{alice.namespace}.wide'
    alice.put(f'/topics/{topic}', {'num_partitions': 5})
    json = kafka.JsonSerializer()
    for i in range(20):
        key = {'type': 'json', 'data': {'id': i}}
        place = alice.write(topic, i, key=key)[0]
        raw = json.serialize(None, None, {'id': i})
        sent = producer.send(topic, b'1', key=raw).get(30)
        assert place['partition'] == sent.partition


def test_compacted_topic_takes_only_records_with_a_key(
    alice: users.User,
) -> None:
    topic = f'{alice.namespace}.states'
    alice.put(f'/topics/{topic}', {'cleanup_policy': 'compact'})
    alice.put(f'/topics/{topic}')  # which leaves the policy as it is
    alice.write(topic, 'on', key={'type': 'string', 'data': 'lab-3'})
    records = {'records': [users.record('off')]}
    assert alice.post(f'/topics/{topic}/records', records) == BAD
    assert users.values(alice.read(topic)) == ['on']


def test_partitions(alice: users.User) -> None:
    topic = f'{alice.namespace}.wide'
    alice.put(f'/topics/{topic}', {'num_partitions': 2})
    assert alice.write(topic, 'x', partition=1)[0] == {
        'partition': 1,
        'offset': 0,
    }
    assert users.values(alice.read(topic, 0)) == []
    assert users.values(alice.read(topic, 1)) == ['x']
    # One wrong partition, and none of the records is written.
    records = [users.record('a'), users.record('b', partition=2)]
    path = f'/topics/{topic}/records'
    assert alice.post(path, {'records': records}) == (404, 'NOT_FOUND')
    assert alice.get(f'/topics/{topic}/partitions/2/records') == (
        404,
        'NOT_FOUND',
    )
    assert alice.read(topic, 0)['records'] == []


def test_where_a_read_starts(alice: users.User, topic: str) -> None:
    alice.write(topic, 'a', 'b', 'c')
    assert users.values(alice.read(topic)) == ['a', 'b', 'c']
    assert users.values(alice.read(topic, offset=1)) == ['b', 'c']
    assert alice.read(topic, offset='latest') == {
        'records': [],
        'next_offset': 3,
    }
    assert alice.read(topic, offset=3)['next_offset'] == 3
    # Past the end, a read starts at the oldest record.
    assert users.values(alice.read(topic, offset=99)) == ['a', 'b', 'c']


def test_read_from_a_time(alice: users.User, topic: str) -> None:
    now = int(time.time() * 1000)
    assert alice.read(topic, timestamp=now) == {'records': [], 'next_offset': 0}
    for value, later in {'a': 0, 'b': 2000, 'c': 1000, 'd': 3000}.items():
        alice.write(topic, value, timestamp=now + later)
    # 'c' is older than 'b', but comes after it.
    for later, found in {0: 'abcd', 1: 'bcd', 2000: 'bcd', 2001: 'd'}.items():
        reply = alice.read(topic, timestamp=now + later)
        assert users.values(reply) == list(found)
    # After the last record, a read starts at the end, and can wait there.
    end = now + 3001
    assert alice.read(topic, timestamp=end) == {'records': [], 'next_offset': 4}
    threading.Timer(1, alice.write, (topic, 'new')).start()
    reply = alice.read(topic, timestamp=end, timeout_ms=10_000)
    assert users.values(reply) == ['new']
    # A number counts more, so a loop can repeat the timestamp.
    assert users.values(alice.read(topic, offset=4, timestamp=now)) == ['new']


def test_read_waits_for_a_record(alice: users.User, topic: str) -> None:
    threading.Timer(1, alice.write, (topic, 'late')).start()
    start = time.monotonic()
    reply = alice.read(topic, timeout_ms=10_000)
    assert users.values(reply) == ['late']
    assert time.monotonic() - start < 5
    start = time.monotonic()
    assert alice.read(topic, offset=1, timeout_ms=1000)['records'] == []
    assert 0.9 < time.monotonic() - start < 4


def test_reads_that_wait_hold_up_nobody(alice: users.User, topic: str) -> None:
    # More than the 40 threads that the routes run on.
    with concurrent.futures.ThreadPoolExecutor(50) as pool:
        for _ in range(50):
            pool.submit(alice.read, topic, timeout_ms=4000)
        time.sleep(1)
        start = time.monotonic()
        alice.get('/topics')
        assert time.monotonic() - start < 1


def test_limits_of_a_reply(
    alice: users.User, topic: str, producer: kafka.KafkaProducer
) -> None:
    for _ in range(501):
        producer.send(topic, b'1')
    producer.flush()
    first = alice.read(topic)
    assert (len(first['records']), first['next_offset']) == (500, 500)
    # A larger record of a Kafka client still comes whole.
    producer.send(topic, b'"' + b'x' * 3_000_000 + b'"').get(30)
    producer.send(topic, b'1').get(30)
    large = alice.read(topic, offset=501)
    assert [r['offset'] for r in large['records']] == [501]
    assert users.values(alice.read(topic, offset=502)) == [1]


def test_limits_of_a_request(alice: users.User, topic: str) -> None:
    path = f'/topics/{topic}/records'
    many = {'records': [users.record(1)] * 501}
    assert alice.post(path, many) == BAD
    assert alice.post(path, {'records': []}) == BAD
    fits = users.record('x' * 1_000_000, 'string')
    assert alice.post(path, {'records': [fits]})[0] == 200
    large = users.record('x' * 1_000_001, 'string')
    assert alice.post(path, {'records': [large]}) == (413, 'TOO_LARGE')
    body = {'records': [users.record('x' * 900_000, 'string')] * 5}
    assert alice.post(path, body) == (413, 'TOO_LARGE')


@pytest.mark.parametrize(
    'record',
    [
        {},
        {'value': 'x'},
        users.record('x', 'text'),
        users.record('not base64', 'binary'),
        users.record('-_-_', 'binary'),  # the URL-safe form
        users.record(5, 'string'),
        users.record('x', partition=-1),
        users.record('x', partition=2**31),
        users.record('x', timestamp=2**63),
        users.record('x', timestamp_ms=1),  # misspelled
        users.record('x', headers=[{'name': 'n', 'value': 'not base64'}]),
    ],
)
def test_records_that_are_refused(
    alice: users.User, topic: str, record: Any
) -> None:
    records = [users.record('fine'), record]
    path = f'/topics/{topic}/records'
    assert alice.post(path, {'records': records}) == BAD
    assert alice.read(topic)['records'] == []


@pytest.mark.parametrize(
    'query',
    [
        'offset=-1',
        'offset=first',
        f'offset={2**63}',
        'timestamp=-1',
        'timestamp=9:00',
        'timeout_ms=10001',
        'value_format=text',
    ],
)
def test_reads_that_are_refused(
    alice: users.User, topic: str, query: str
) -> None:
    path = f'/topics/{topic}/partitions/0/records?{query}'
    assert alice.get(path) == BAD
