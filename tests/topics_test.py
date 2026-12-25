"""KafkaTopics on a real Kafka: two faults that no route can show."""

import time
import uuid
from typing import Any

import kafka
import kafka.errors
import pytest

from tests.contract import conftest
from web_service import topics


@pytest.fixture
def kafka_topics() -> topics.KafkaTopics:
    return topics.KafkaTopics(bootstrap_servers=conftest.KAFKA.split(','))


def test_broker_that_just_started_is_not_believed(
    kafka_topics: topics.KafkaTopics, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def know_nothing(*_: Any) -> dict[str, list[Any]]:
        return {'brokers': [], 'topics': []}

    monkeypatch.setattr(
        kafka.KafkaAdminClient, '_get_cluster_metadata', know_nothing
    )
    with pytest.raises(kafka.errors.BrokerNotAvailableError):
        kafka_topics.all()


def test_producer_rests_after_a_deletion(
    kafka_topics: topics.KafkaTopics,
) -> None:
    namespace = f'team-{uuid.uuid4().hex[:8]}'
    topic = f'{namespace}.readings'
    kafka_topics.create(topic, 1, [namespace])
    kafka_topics.produce(topic, [{'value': b'x', 'partition': 0}])
    kafka_topics.delete(topic)
    time.sleep(1.5)  # until the producer knows that the topic is gone
    before = time.process_time()
    time.sleep(1)
    assert time.process_time() - before < 0.5  # seconds of the processor
