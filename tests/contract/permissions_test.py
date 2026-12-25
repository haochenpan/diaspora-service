"""Permissions: who can do what with a topic or a namespace of someone else."""

import uuid

from tests.contract import users

READ, WRITE = {'access': 'read'}, {'access': 'write'}
OFFSETS = {'offsets': [{'partition': 0, 'offset': 1}]}
OK, DENIED, HIDDEN = (204, None), (403, 'PERMISSION_DENIED'), (404, 'NOT_FOUND')


def _attempts(user: users.User, topic: str, group: str) -> dict[str, int]:
    """Returns the status of everything that a user can try on a topic."""
    namespace = topic.split('.')[0]
    records = {'records': [users.record('x')]}
    offsets = f'/consumer-groups/{group}/offsets/{topic}'
    tried = {
        'describe': user.get(f'/topics/{topic}'),
        'read': user.get(f'/topics/{topic}/partitions/0/records'),
        'see offsets': user.get(offsets),
        'write': user.post(f'/topics/{topic}/records', records),
        'commit': user.post(offsets, OFFSETS),
        'add partitions': user.put(f'/topics/{topic}', {'num_partitions': 2}),
        'create a topic': user.put(f'/topics/{namespace}.another'),
        'list permissions': user.get(f'/topics/{topic}/permissions'),
        'share': user.put(f'/topics/{topic}/permissions/{uuid.uuid4()}', READ),
        'unshare': user.delete(f'/topics/{topic}/permissions/{uuid.uuid4()}'),
        'delete': user.delete(f'/topics/{topic}'),
    }
    return {what: status for what, (status, _) in tried.items()}


def test_nobody_sees_a_topic_that_is_not_shared(
    alice: users.User, bob: users.User
) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}')
    seen = _attempts(bob, topic, f'{alice.namespace}.workers')
    assert set(seen.values()) == {404}
    assert bob.get('/topics') == (200, {'topics': []})
    # A missing topic looks the same.
    missing = _attempts(bob, f'{alice.namespace}.none', f'{bob.namespace}.g')
    assert set(missing.values()) == {404}


def test_read_and_write_access_to_a_topic(
    alice: users.User, bob: users.User
) -> None:
    topic = f'{alice.namespace}.readings'
    group = f'{bob.namespace}.workers'  # a permission on a topic has no group
    path = f'/topics/{topic}/permissions/{bob.id}'
    alice.put(f'/topics/{topic}')

    assert alice.put(path, READ) == (201, None)
    assert alice.put(path, READ) == (204, None)
    seen = _attempts(bob, topic, group)
    assert seen == {
        'describe': 200,
        'read': 200,
        'see offsets': 200,
        'write': 403,
        'commit': 204,
        'add partitions': 403,
        'create a topic': 404,
        'list permissions': 403,
        'share': 403,
        'unshare': 403,
        'delete': 403,
    }
    listed = {'name': topic, 'num_partitions': 1, 'access': 'read'}
    assert bob.get('/topics') == (200, {'topics': [listed]})
    assert bob.get(
        f'/consumer-groups/{alice.namespace}.workers/offsets/{topic}'
    ) == (404, 'NOT_FOUND')

    assert alice.put(path, WRITE) == (204, None)
    assert _attempts(bob, topic, group) == seen | {'write': 200}
    given = {'user': bob.id, 'access': 'write'}
    permissions = alice.get(f'/topics/{topic}/permissions')
    assert permissions == (200, {'permissions': [given]})


def test_read_and_write_access_to_a_namespace(
    alice: users.User, bob: users.User, team: str
) -> None:
    alice.put(f'/namespaces/{team}')
    alice.put(f'/topics/{team}.before')
    path = f'/namespaces/{team}/permissions/{bob.id}'
    assert alice.put(path, READ) == (201, None)
    alice.put(f'/topics/{team}.after')
    for topic in (f'{team}.before', f'{team}.after'):
        assert _attempts(bob, topic, f'{team}.workers') == {
            'describe': 200,
            'read': 200,
            'see offsets': 200,
            'write': 403,
            'commit': 403,
            'add partitions': 403,
            'create a topic': 403,
            'list permissions': 403,
            'share': 403,
            'unshare': 403,
            'delete': 403,
        }
    assert alice.put(path, WRITE) == (204, None)
    seen = _attempts(bob, f'{team}.after', f'{team}.workers')
    assert (seen['write'], seen['commit']) == (200, 204)
    assert {'name': team, 'access': 'write'} in (
        bob.get('/namespaces')[1]['namespaces']
    )
    assert bob.delete(f'/namespaces/{team}') == DENIED


def test_wider_permission_counts(
    alice: users.User, bob: users.User, team: str
) -> None:
    alice.put(f'/namespaces/{team}')
    alice.put(f'/topics/{team}.readings')
    alice.put(f'/namespaces/{team}/permissions/{bob.id}', WRITE)
    alice.put(f'/topics/{team}.readings/permissions/{bob.id}', READ)
    bob.write(f'{team}.readings', 'x')
    assert bob.get('/topics')[1]['topics'][0]['access'] == 'write'


def test_similar_name_stays_closed(
    alice: users.User, bob: users.User, team: str
) -> None:
    alice.put(f'/namespaces/{team}')
    alice.put(f'/namespaces/{team}-2')
    alice.put(f'/topics/{team}-2.readings')
    alice.put(f'/namespaces/{team}/permissions/{bob.id}', WRITE)
    assert bob.get(f'/topics/{team}-2.readings') == HIDDEN


def test_either_side_ends_a_permission(
    alice: users.User, bob: users.User
) -> None:
    topic = f'{alice.namespace}.readings'
    path = f'/topics/{topic}/permissions/{bob.id}'
    alice.put(f'/topics/{topic}')
    for user in (alice, bob):
        alice.put(path, READ)
        assert user.delete(path) == OK
        assert user.delete(path) == HIDDEN
        assert bob.get(f'/topics/{topic}') == HIDDEN


def test_permissions_that_are_refused(
    alice: users.User, bob: users.User
) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}')
    refused = (400, 'INVALID_REQUEST')
    path = f'/topics/{topic}/permissions'
    assert alice.put(f'{path}/{bob.id}', {'access': 'owner'}) == refused
    assert alice.put(f'{path}/{alice.id}', READ) == refused
    assert alice.put(f'{path}/bob', READ) == refused
    none = f'/topics/{alice.namespace}.none/permissions'
    assert alice.put(f'{none}/{bob.id}', READ) == HIDDEN
    assert alice.get(none) == HIDDEN


def test_permission_ends_with_its_topic(
    alice: users.User, bob: users.User
) -> None:
    topic = f'{alice.namespace}.readings'
    alice.put(f'/topics/{topic}')
    alice.put(f'/topics/{topic}/permissions/{bob.id}', READ)
    alice.delete(f'/topics/{topic}')
    alice.put(f'/topics/{topic}')
    assert bob.get(f'/topics/{topic}') == HIDDEN
    none: dict[str, list[str]] = {'permissions': []}
    assert alice.get(f'/topics/{topic}/permissions') == (200, none)


def test_at_most_ten_are_shared_with_a_user(url: str, bob: users.User) -> None:
    given = []
    for _ in range(11):
        owner = users.User(url)
        given.append(
            owner.put(
                f'/namespaces/{owner.namespace}/permissions/{bob.id}', READ
            )
        )
    assert given == [(201, None)] * 10 + [(409, 'LIMIT_EXCEEDED')]
