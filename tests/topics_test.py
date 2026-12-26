"""KafkaTopics on a real Kafka: faults that no route can show."""

import concurrent.futures
import time
import uuid
from typing import Any

import kafka
import kafka.errors
import pytest
from kafka.protocol import metadata

from tests.contract import conftest
from web_service import core, topics


@pytest.fixture
def kafka_topics() -> topics.KafkaTopics:
    return topics.KafkaTopics(bootstrap_servers=conftest.KAFKA.split(','))


def test_broker_that_just_started_is_not_believed(
    kafka_topics: topics.KafkaTopics, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def know_nothing(request: Any, *_: Any) -> metadata.MetadataResponse:
        assert not request.include_topic_authorized_operations  # it is slow
        return metadata.MetadataResponse(brokers=[], topics=[])

    monkeypatch.setattr(kafka_topics._admin._manager, 'send', know_nothing)
    with pytest.raises(kafka.errors.BrokerNotAvailableError):
        kafka_topics.all()


def test_kafka_cleans_up_small_topics_too(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = f'team-{uuid.uuid4().hex[:8]}.readings'
    kafka_topics.create(topic, 1, [])
    kafka_topics.create(topic, None, [], core.MIN_RETENTION_MS, 'compact')
    admin: Any = kafka_topics._admin
    resource = kafka.admin.ConfigResource('TOPIC', topic)
    changed = admin.describe_configs([resource])['topic'][topic]
    assert {name: config['value'] for name, config in changed.items()} == {
        'retention.ms': '3600000',
        'segment.ms': '3600000',  # 7 days by default
        'cleanup.policy': 'compact',
        'max.compaction.lag.ms': '86400000',  # endless by default
    }
    with pytest.raises(kafka.errors.KafkaError, match='at least 1'):
        kafka_topics.create(topic, None, [], -2)  # which no route lets through


def test_group_is_found_after_it_moved_to_another_broker(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = group = f'team-{uuid.uuid4().hex[:8]}.readings'
    kafka_topics.create(topic, 1, [])
    kafka_topics.commit(group, topic, {0: 1})
    cluster = kafka_topics._admin._manager.cluster
    ((key, broker),) = cluster._coordinators.items()
    others = {b.node_id for b in cluster.brokers()} - {broker}
    cluster._coordinators[key] = others.pop()
    assert kafka_topics.committed(group, topic) == {0: 1}


def test_read_counts_what_a_client_compressed(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = f'team-{uuid.uuid4().hex[:8]}.readings'
    kafka_topics.create(topic, 1, [])
    with kafka.KafkaProducer(
        bootstrap_servers=conftest.KAFKA, compression_type='gzip'
    ) as producer:
        for _ in range(3):
            producer.send(topic, bytes(600_000))
    records, next_offset = kafka_topics.read(topic, 0, 'earliest')
    assert (len(records), next_offset) == (2, 2)  # over 1 MiB with the second


def test_refused_record_does_not_end_all_writes(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = f'team-{uuid.uuid4().hex[:8]}.readings'
    limit = {'message.timestamp.after.max.ms': '1000'}  # into the future
    admin: Any = kafka_topics._admin
    admin.create_topics({topic: {'num_partitions': 1, 'configs': limit}})
    kafka_topics._wait_for_brokers(topic, 1, time.monotonic() + 30)
    record = {'value': b'x', 'partition': 0}
    with pytest.raises(kafka.errors.InvalidTimestampError):
        kafka_topics.produce(topic, [record | {'timestamp_ms': 2**62}])
    assert kafka_topics.produce(topic, [record])[0].offset == 0


def test_record_without_a_key_gives_the_reason(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = f'team-{uuid.uuid4().hex[:8]}.states'
    kafka_topics.create(topic, 1, [], None, 'compact')
    records = [{'value': b'x', 'key': b'k', 'partition': 0}] * 100
    records.append({'value': b'x', 'partition': 0})
    with pytest.raises(kafka.errors.InvalidRecordError):
        kafka_topics.produce(topic, records)


def test_records_keep_their_order_when_sent_again(
    kafka_topics: topics.KafkaTopics,
) -> None:
    topic = f'team-{uuid.uuid4().hex[:8]}.readings'
    kafka_topics.create(topic, 1, [])
    sender: Any = kafka_topics._producer._sender
    complete = sender._complete_batch

    def refuse_once(batch: Any, reply: Any) -> None:
        if not batch.attempts:
            reply.error_code = kafka.errors.NotLeaderForPartitionError.errno
        complete(batch, reply)

    sender._complete_batch = refuse_once
    records = [{'value': bytes(1000), 'partition': 0}] * 200  # many batches
    offsets = [done.offset for done in kafka_topics.produce(topic, records)]
    assert offsets == sorted(offsets)


def test_topics_are_created_while_others_write(
    kafka_topics: topics.KafkaTopics,
) -> None:
    namespace = f'team-{uuid.uuid4().hex[:8]}'
    busy = f'{namespace}.busy'
    kafka_topics.create(busy, 20, [])
    end = time.monotonic() + 5

    def write(partition: int) -> None:
        while time.monotonic() < end:
            kafka_topics.produce(
                busy, [{'value': b'x', 'partition': partition}]
            )

    with concurrent.futures.ThreadPoolExecutor(20) as pool:
        writers = pool.map(write, range(20))
        time.sleep(1)
        for i in range(5):
            kafka_topics.create(f'{namespace}.new-{i}', 1, [])
        assert time.monotonic() < end
        list(writers)  # raises the error of a writer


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
