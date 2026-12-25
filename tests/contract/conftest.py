"""Starts the service for the contract tests, and gives them users.

Kafka is real, with two brokers. AWS is simulated by moto, and Globus by a
stand-in for which a token is the user's ID. See service.py.
"""

import os
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator

import httpx
import kafka
import pytest

from tests.contract import users

KAFKA = os.environ.get('TEST_KAFKA', '127.0.0.1:19092,127.0.0.1:19093')


@pytest.fixture(scope='session')
def url() -> Iterator[str]:
    """The address of a running service."""
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    service = subprocess.Popen(
        [sys.executable, '-m', 'tests.contract.service', str(port), KAFKA]
    )
    for _ in range(300):
        try:
            httpx.get(f'http://127.0.0.1:{port}/openapi.json')
            break
        except httpx.ConnectError:
            assert service.poll() is None, 'The service did not start'
            time.sleep(0.1)
    yield f'http://127.0.0.1:{port}/api/v4'
    service.terminate()
    service.wait(30)


@pytest.fixture
def alice(url: str) -> users.User:
    return users.User(url)


@pytest.fixture
def bob(url: str) -> users.User:
    return users.User(url)


@pytest.fixture
def team() -> str:
    """A name for a new namespace."""
    return f'team-{uuid.uuid4().hex[:8]}'


@pytest.fixture(scope='session')
def kafka_servers() -> str:
    """The addresses of Kafka."""
    return KAFKA


@pytest.fixture(scope='session')
def producer(kafka_servers: str) -> Iterator[kafka.KafkaProducer]:
    """A Kafka client that writes bytes, without the service."""
    with kafka.KafkaProducer(
        bootstrap_servers=kafka_servers.split(','),
        max_request_size=8_388_608,
        metadata_max_age_ms=1000,
    ) as client:
        yield client
