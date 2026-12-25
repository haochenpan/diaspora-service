"""Namespaces: names, owners, limits and deletion."""

import pytest

from tests.contract import users


def test_default_namespace_always_exists(alice: users.User) -> None:
    default = {'name': alice.namespace, 'access': 'owner'}
    assert alice.get('/namespaces') == (200, {'namespaces': [default]})
    # Deleting it ends only its permissions, and it can be repeated.
    for _ in range(2):
        assert alice.delete(f'/namespaces/{alice.namespace}') == (204, None)
    assert alice.get('/namespaces') == (200, {'namespaces': [default]})


def test_create_twice_and_delete_twice(alice: users.User, team: str) -> None:
    assert alice.put(f'/namespaces/{team}') == (201, None)
    assert alice.put(f'/namespaces/{team}') == (204, None)
    assert {'name': team, 'access': 'owner'} in (
        alice.get('/namespaces')[1]['namespaces']
    )
    assert alice.delete(f'/namespaces/{team}') == (204, None)
    assert alice.delete(f'/namespaces/{team}') == (404, 'NOT_FOUND')


def test_name_has_one_owner(
    alice: users.User, bob: users.User, team: str
) -> None:
    alice.put(f'/namespaces/{team}')
    assert bob.put(f'/namespaces/{team}') == (409, 'NAMESPACE_TAKEN')
    assert bob.delete(f'/namespaces/{team}') == (404, 'NOT_FOUND')


@pytest.mark.parametrize(
    'name', ['ab', 'a' * 33, 'Team', 'my_team', '-team', 'team-', 'amazon']
)
def test_names_that_are_refused(alice: users.User, name: str) -> None:
    assert alice.put(f'/namespaces/{name}') == (400, 'INVALID_REQUEST')


def test_default_name_of_someone_else_is_refused(
    alice: users.User, bob: users.User
) -> None:
    refused = (400, 'INVALID_REQUEST')
    assert bob.put(f'/namespaces/{alice.namespace}') == refused


def test_user_owns_at_most_five(alice: users.User, team: str) -> None:
    made = [alice.put(f'/namespaces/{team}-{i}') for i in range(5)]
    assert made == [(201, None)] * 4 + [(409, 'LIMIT_EXCEEDED')]
    # Repeating a create at the limit still succeeds.
    assert alice.put(f'/namespaces/{team}-0') == (204, None)


def test_only_an_empty_one_is_deleted(alice: users.User, team: str) -> None:
    alice.put(f'/namespaces/{team}')
    alice.put(f'/topics/{team}.readings')
    refused = (409, 'NAMESPACE_NOT_EMPTY')
    assert alice.delete(f'/namespaces/{team}') == refused
    alice.delete(f'/topics/{team}.readings')
    assert alice.delete(f'/namespaces/{team}') == (204, None)


def test_next_owner_starts_without_permissions(
    alice: users.User, bob: users.User, team: str
) -> None:
    alice.put(f'/namespaces/{team}')
    alice.put(f'/namespaces/{team}/permissions/{bob.id}', {'access': 'read'})
    alice.delete(f'/namespaces/{team}')
    assert team not in str(bob.get('/namespaces'))
    assert bob.put(f'/namespaces/{team}') == (201, None)
    empty: dict[str, list[str]] = {'permissions': []}
    assert bob.get(f'/namespaces/{team}/permissions') == (200, empty)
