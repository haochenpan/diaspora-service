"""Topics: names, partitions, limits and deletion."""

import concurrent.futures
from typing import Any

import pytest

from tests.contract import users


def test_create_twice_and_delete_twice(alice: users.User) -> None:
    topic = f'{alice.namespace}.readings'
    assert alice.put(f'/topics/{topic}') == (201, None)
    assert alice.put(f'/topics/{topic}') == (204, None)
    listed = {'name': topic, 'num_partitions': 1, 'access': 'owner'}
    assert alice.get('/topics') == (200, {'topics': [listed]})
    assert alice.delete(f'/topics/{topic}') == (204, None)
    assert alice.delete(f'/topics/{topic}') == (404, 'NOT_FOUND')
    assert alice.get(f'/topics/{topic}') == (404, 'NOT_FOUND')
    assert alice.get('/topics') == (200, {'topics': []})


def test_partitions_can_only_be_added(alice: users.User) -> None:
    path = f'/topics/{alice.namespace}.readings'
    assert alice.put(path, {'num_partitions': 3}) == (201, None)
    assert alice.put(path, {'num_partitions': 5}) == (204, None)
    # A new partition works at once.
    alice.write(f'{alice.namespace}.readings', 'x', partition=4)
    assert alice.put(path) == (204, None)  # no number changes nothing
    refused = (400, 'INVALID_REQUEST')
    assert alice.put(path, {'num_partitions': 2}) == refused
    assert alice.put(path, {'num_partitions': 0}) == refused
    assert alice.put(path, {'partitions': 9}) == refused  # misspelled
    assert len(alice.get(path)[1]['partitions']) == 5


@pytest.mark.parametrize(
    ('body', 'status'),
    [
        ({'retention_ms': 3_600_000, 'cleanup_policy': 'compact'}, 204),
        ({'retention_ms': 2_592_000_000, 'cleanup_policy': 'delete'}, 204),
        ({'retention_ms': 3_599_999}, 400),
        ({'retention_ms': 2_592_000_001}, 400),
        ({'cleanup_policy': 'compact,delete'}, 400),
    ],
)
def test_settings(alice: users.User, body: dict[str, Any], status: int) -> None:
    path = f'/topics/{alice.namespace}.readings'
    alice.put(path)
    assert alice.put(path, body)[0] == status


def test_what_a_topic_holds(alice: users.User) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}', {'num_partitions': 2})
    alice.write(topic, 'a', 'b', partition=1)
    empty = {'partition': 0, 'earliest': 0, 'latest': 0, 'num_records': 0}
    full = {'partition': 1, 'earliest': 0, 'latest': 2, 'num_records': 2}
    assert alice.get(f'/topics/{topic}') == (200, {'partitions': [empty, full]})


def test_deleted_topic_starts_again_empty(alice: users.User) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}', {'num_partitions': 2})
    alice.write(topic, 'old')
    for _ in range(5):
        assert alice.delete(f'/topics/{topic}') == (204, None)
        assert alice.put(f'/topics/{topic}') == (201, None)
        alice.write(topic, 'new')
        assert users.values(alice.read(topic)) == ['new']


@pytest.mark.parametrize(
    'name', ['ab', 'a' * 33, 'a.b', '-abc', 'abc_', 'a b c']
)
def test_names_that_are_refused(alice: users.User, name: str) -> None:
    refused = (400, 'INVALID_REQUEST')
    assert alice.put(f'/topics/{alice.namespace}.{name}') == refused


def test_topic_needs_a_namespace_of_the_caller(
    alice: users.User, bob: users.User, team: str
) -> None:
    assert alice.put(f'/topics/{team}.readings') == (404, 'NOT_FOUND')
    assert alice.put(f'/topics/{bob.namespace}.mine') == (404, 'NOT_FOUND')


def test_user_owns_at_most_fifty_partitions(alice: users.User) -> None:
    ns = alice.namespace

    def create(i: int) -> tuple[int, str | None]:
        return alice.put(f'/topics/{ns}.many-{i}', {'num_partitions': 5})

    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        made = sorted(pool.map(create, range(12)), key=str)
    assert made == [(201, None)] * 10 + [(409, 'LIMIT_EXCEEDED')] * 2
    # At the limit, a repeated create still succeeds, and more is refused.
    topic = alice.get('/topics')[1]['topics'][0]['name']
    assert alice.put(f'/topics/{topic}', {'num_partitions': 5}) == (204, None)
    more = alice.put(f'/topics/{topic}', {'num_partitions': 6})
    assert more == (409, 'LIMIT_EXCEEDED')
