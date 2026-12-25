"""Committed offsets of consumer groups, over HTTP and with Kafka clients."""

import kafka

from tests.contract import users


def _offsets(**by_partition: int) -> dict[str, list[dict[str, int]]]:
    """Returns a body. p0=4 is offset 4 in partition 0."""
    return {
        'offsets': [
            {'partition': int(p[1:]), 'offset': o}
            for p, o in by_partition.items()
        ]
    }


def test_commit_changes_only_its_partitions(alice: users.User) -> None:
    topic = f'{alice.namespace}.readings'
    path = f'/consumer-groups/{alice.namespace}.workers/offsets/{topic}'
    alice.put(f'/topics/{topic}', {'num_partitions': 3})
    assert alice.get(path) == (200, _offsets())
    assert alice.post(path, _offsets(p0=4, p2=1)) == (204, None)
    assert alice.post(path, _offsets(p1=2)) == (204, None)
    assert alice.get(path) == (200, _offsets(p0=4, p1=2, p2=1))
    # If a partition does not exist, nothing is committed.
    assert alice.post(path, _offsets(p0=9, p3=1)) == (404, 'NOT_FOUND')
    assert alice.get(path) == (200, _offsets(p0=4, p1=2, p2=1))
    missing = path.replace('readings', 'none')
    assert alice.get(missing) == (404, 'NOT_FOUND')
    assert alice.post(missing, _offsets(p0=1)) == (404, 'NOT_FOUND')


def test_kafka_client_continues_from_a_commit(
    alice: users.User, kafka_servers: str
) -> None:
    topic = f'{alice.namespace}.readings'
    group = f'{alice.namespace}.workers'
    path = f'/consumer-groups/{group}/offsets/{topic}'
    alice.put(f'/topics/{topic}')
    alice.write(topic, 'a', 'b', 'c')
    alice.post(path, _offsets(p0=1))
    consumer = kafka.KafkaConsumer(
        topic,
        group_id=group,
        bootstrap_servers=kafka_servers.split(','),
        consumer_timeout_ms=5000,
    )
    assert next(consumer).value == b'"b"'
    consumer.commit()
    # While the client is in the group, nobody else can commit.
    assert alice.post(path, _offsets(p0=0)) == (409, 'GROUP_IN_USE')
    consumer.close(autocommit=False)
    assert alice.get(path) == (200, _offsets(p0=2))
    assert alice.post(path, _offsets(p0=0)) == (204, None)


def test_names_of_groups_that_are_refused(alice: users.User) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}')
    for group in ('workers', f'{alice.namespace}.a.b', f'{alice.namespace}.'):
        path = f'/consumer-groups/{group}/offsets/{topic}'
        assert alice.get(path) == (400, 'INVALID_REQUEST')
