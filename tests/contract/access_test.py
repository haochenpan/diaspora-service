"""Signing in, access keys for Kafka, and the form of every error."""

import time

import httpx
import pytest

from tests.contract import users


@pytest.mark.parametrize(
    'authorization',
    [
        None,
        'Bearer',
        'Bearer expired',
        'Bearer other:3f0c6f6e-7b1c-4d3a-9f53-0a4f1c1d2e3b',
    ],
)
def test_request_without_a_valid_token(
    url: str, authorization: str | None
) -> None:
    headers = {'Authorization': authorization} if authorization else {}
    reply = httpx.get(f'{url}/topics', headers=headers)
    assert reply.status_code == 401
    assert reply.json()['code'] == 'NOT_SIGNED_IN'
    assert reply.headers['WWW-Authenticate'] == 'Bearer'


def test_failure_of_globus(alice: users.User) -> None:
    alice.http.headers['Authorization'] = f'Bearer broken:{alice.id}'
    assert alice.get('/topics') == (502, 'UPSTREAM_FAILED')


def test_key_is_new_each_time(alice: users.User) -> None:
    keys = [alice.post('/key')[1] for _ in range(2)]
    for key in keys:
        assert set(key) == {
            'access_key',
            'secret_key',
            'session_token',
            'expires_at',
            'bootstrap_servers',
        }
        assert 880 < key['expires_at'] - time.time() <= 901
    assert keys[0]['access_key'] != keys[1]['access_key']


def test_request_that_no_route_takes(alice: users.User) -> None:
    assert alice.get('/nope') == (404, 'NOT_FOUND')
    assert alice.get('/key') == (404, 'NOT_FOUND')  # only POST


def test_body_that_is_not_json(alice: users.User) -> None:
    for body in (b'{', b'\xff'):
        reply = alice.http.put(
            f'/topics/{alice.namespace}.readings', content=body
        )
        assert reply.status_code == 400
        assert reply.json()['code'] == 'INVALID_REQUEST'


def test_documentation_is_at_the_root(url: str) -> None:
    root = httpx.URL(url).copy_with(path='/')
    assert 'Octopus' in httpx.get(root).text
