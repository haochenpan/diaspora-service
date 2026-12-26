"""Topics, records and committed offsets, in Kafka."""

import collections
import time
from collections.abc import Collection
from typing import Any, Literal, override

import kafka
import kafka.errors
import kafka.record
from kafka.consumer import fetcher
from kafka.producer import future
from kafka.protocol import consumer, metadata

from web_service import core

_WAIT_SECONDS = 30  # that a request waits for Kafka to finish something
_THREADS = 40  # that FastAPI runs routes on
_MAX_COMPACTION_LAG_MS = 86_400_000  # a day


def _metadata_request(
    topics: Collection[str] | None,
) -> metadata.MetadataRequest:
    """Returns a request that describes these topics, or all of them.

    The one in kafka-python's admin client also asks what the service may do
    with each topic. Amazon MSK takes tens of milliseconds for each answer.
    """
    topic = metadata.MetadataRequest.MetadataRequestTopic
    return metadata.MetadataRequest(
        topics=None if topics is None else [topic(name=t) for t in topics],
        allow_auto_topic_creation=False,
    )


class _AdminClient(kafka.KafkaAdminClient):
    """Does not believe a broker that just started.

    For a moment, such a broker knows no brokers, and says that no topic
    exists.
    """

    async def _get_cluster_metadata(
        self, topics: Collection[str] | None
    ) -> Any:
        found = await self._manager.send(_metadata_request(topics))
        if not found.brokers:
            raise kafka.errors.BrokerNotAvailableError
        return found.to_dict()


class _Batches(collections.defaultdict[kafka.TopicPartition, Any]):
    """The records that wait in the producer, by partition.

    kafka-python looks up the leader of each partition listed here, and tries
    again without a pause if there is none. That would never end after a topic
    is deleted, so a partition is listed only while records wait.
    """

    def keys(self) -> Any:
        return [place for place, batches in list(self.items()) if batches]


class KafkaTopics(core.Topics):
    """Shares one producer and one admin client between all requests.

    Both do their network calls on a thread of their own.
    """

    def __init__(self, **settings: Any) -> None:
        """Connects to Kafka, with these settings of kafka-python."""
        settings['max_in_flight_requests_per_connection'] = _THREADS
        # Both learn within a second of a new partition, and of a broker that
        # is back. The default is 5 minutes.
        settings['metadata_max_age_ms'] = 1000
        self._producer = kafka.KafkaProducer(
            **settings,
            # It gives up with the request, and stores nothing minutes later.
            delivery_timeout_ms=_WAIT_SECONDS * 1000,
            max_block_ms=_WAIT_SECONDS * 1000,
            # The batches of a partition go out one after the other, so each is
            # as large as what one read returns.
            batch_size=core.MAX_READ_BYTES,
            # With a producer ID, one failure of Kafka could end the writes of
            # all users until a restart.
            enable_idempotence=False,
        )
        # Without that ID, only this keeps the records of a partition in order.
        self._producer._sender.config['guarantee_message_order'] = True
        self._producer._accumulator._batches = _Batches(collections.deque)
        self._admin = _AdminClient(**settings)

    # --- Topics.

    @override
    def all(self) -> dict[str, int]:
        return {
            topic['name']: len(topic['partitions'])
            for topic in self._admin.describe_topics()
        }

    @override
    def create(
        self,
        topic: str,
        num_partitions: int | None,
        owned_namespaces: Collection[str],
        retention_ms: int | None = None,
        cleanup_policy: Literal['delete', 'compact'] | None = None,
    ) -> bool:
        until = time.monotonic() + _WAIT_SECONDS
        topics = self.all()
        current = topics.get(topic, 0)
        wanted = num_partitions or current or 1
        if wanted < current:
            raise core.ServiceError(
                core.ErrorCode.INVALID_REQUEST,
                f'{topic} has {current} partitions, and Kafka cannot remove '
                'any',
            )
        used = sum(
            partitions
            for name, partitions in topics.items()
            if core.namespace_of(name) in owned_namespaces
        )
        added = wanted - current
        if added and used + added > core.MAX_PARTITIONS:
            raise core.ServiceError(
                core.ErrorCode.LIMIT_EXCEEDED,
                f'Your topics have {used} of {core.MAX_PARTITIONS} partitions',
            )
        # Kafka deletes and compacts only files that it has finished. By default
        # it fills one for 7 days, or up to 1 GiB.
        configs = {
            'retention.ms': retention_ms,
            'segment.ms': retention_ms,
            'cleanup.policy': cleanup_policy,
            'max.compaction.lag.ms': cleanup_policy and _MAX_COMPACTION_LAG_MS,
        }
        configs = {name: value for name, value in configs.items() if value}
        if not current:
            self._admin.create_topics(
                {topic: {'num_partitions': wanted, 'configs': configs}}
            )
        elif added:
            self._admin.create_partitions({topic: wanted})
        if current and configs:
            resource = kafka.admin.ConfigResource('TOPIC', topic, configs)
            done = self._admin.alter_configs(
                [resource], raise_on_unknown=False
            )['topic'][topic]
            if done != 'OK':  # kafka-python returns the error as text
                raise kafka.errors.KafkaError(done)
        self._wait_for_brokers(topic, wanted, until)
        while len(self._producer.partitions_for(topic)) != wanted:
            _pause(until)
        return not current

    @override
    def delete(self, topic: str) -> None:
        until = time.monotonic() + _WAIT_SECONDS
        self._admin.delete_topics([topic])
        self._wait_for_brokers(topic, 0, until)
        while True:  # until Kafka would take the name again
            try:
                self._admin.create_topics([topic], validate_only=True)
                return
            except kafka.errors.TopicAlreadyExistsError:
                _pause(until)

    @override
    def describe(self, topic: str) -> dict[int, range]:
        places = [
            kafka.TopicPartition(topic, partition)
            for partition in self._leaders(topic)
        ]
        earliest = self._offsets(places, kafka.OffsetSpec.EARLIEST)
        latest = self._offsets(places, kafka.OffsetSpec.LATEST)
        return {p: range(earliest[p], latest[p]) for p in sorted(earliest)}

    # --- Records.

    @override
    def produce(
        self, topic: str, records: list[dict[str, Any]]
    ) -> list[future.RecordMetadata]:
        chosen = {r['partition'] for r in records} - {None}
        self._require_partitions(topic, chosen)
        futures = [self._producer.send(topic, **record) for record in records]
        # A compacted topic refuses a record without a key, and with it others
        # that were sent together. Only the error of the first one says why.
        for record, sent in zip(records, futures, strict=True):
            if record.get('key') is None:
                sent.get()
        return [f.get() for f in futures]

    @override
    def read(
        self,
        topic: str,
        partition: int,
        offset: int | Literal['earliest', 'latest'],
        timestamp: int | None = None,
    ) -> tuple[list[fetcher.ConsumerRecord], int]:
        place = kafka.TopicPartition(topic, partition)
        if isinstance(offset, str) and timestamp is not None:
            # In this order, no record that comes in between is skipped.
            latest = self._offsets([place], kafka.OffsetSpec.LATEST)[partition]
            found = self._offsets([place], timestamp)[partition]
            offset = latest if found < 0 else found
        elif isinstance(offset, str):
            spec = kafka.OffsetSpec[offset.upper()]
            offset = self._offsets([place], spec)[partition]
        try:
            return self._fetch(place, offset)
        except kafka.errors.OffsetOutOfRangeError:
            earliest = self._offsets([place], kafka.OffsetSpec.EARLIEST)
            return self._fetch(place, earliest[partition])

    # --- Committed offsets.

    @override
    def committed(self, group: str, topic: str) -> dict[int, int]:
        self._leaders(topic)  # refuses a topic that is missing
        self._forget_coordinators()
        found = self._admin.list_group_offsets(group)[group]
        return {
            place.partition: commit.offset
            for place, commit in sorted(found.items())
            if place.topic == topic
        }

    @override
    def commit(self, group: str, topic: str, offsets: dict[int, int]) -> None:
        self._require_partitions(topic, set(offsets))
        commits = {
            kafka.TopicPartition(topic, partition): kafka.OffsetAndMetadata(o)
            for partition, o in offsets.items()
        }
        self._forget_coordinators()
        done = self._admin.alter_group_offsets(group, commits)
        for error in done.values():
            if error is not kafka.errors.NoError:
                raise error

    # --- Private.

    def _forget_coordinators(self) -> None:
        """Makes kafka-python ask again which broker keeps a group's offsets.

        It remembers the first answer, but a broker that restarts hands its
        groups to another one.
        """
        self._admin._manager.cluster._coordinators.clear()

    def _wait_for_brokers(
        self, topic: str, partitions: int, until: float
    ) -> None:
        """Waits until every broker knows a topic with so many partitions.

        One broker can be behind the others.
        """
        manager = self._admin._manager
        request = _metadata_request([topic])
        for broker in manager.cluster.brokers():
            while True:
                reply = manager.run(manager.send, request, broker.node_id)
                leaders = [p.leader_id for p in reply.topics[0].partitions]
                ready = len(leaders) == partitions and -1 not in leaders
                if ready and reply.brokers:  # see _AdminClient
                    break
                _pause(until)

    def _leaders(self, topic: str) -> dict[int, int]:
        """Returns the broker that leads each partition of a topic."""
        found = self._admin.describe_topics([topic])[0]
        if found['error_code']:
            raise kafka.errors.for_code(found['error_code'])
        return {
            partition['partition_index']: partition['leader_id']
            for partition in found['partitions']
        }

    def _require_partitions(self, topic: str, partitions: set[int]) -> None:
        """Refuses a topic that lacks one of these partitions, or is missing."""
        if not partitions <= self._leaders(topic).keys():
            raise kafka.errors.UnknownTopicOrPartitionError

    def _offsets(
        self, places: list[kafka.TopicPartition], spec: int
    ) -> dict[int, int]:
        """Returns the earliest or the latest offset of these partitions.

        If spec is a time, it is that of the first record from then on, or -1.
        """
        found = self._admin.list_partition_offsets(dict.fromkeys(places, spec))
        return {place.partition: o.offset for place, o in found.items()}

    def _fetch(
        self, place: kafka.TopicPartition, offset: int
    ) -> tuple[list[fetcher.ConsumerRecord], int]:
        """Asks the leader of a partition once for records from an offset."""
        leaders = self._leaders(place.topic)
        if place.partition not in leaders:
            raise kafka.errors.UnknownTopicOrPartitionError
        request = consumer.FetchRequest(
            max_wait_ms=0,
            max_bytes=core.MAX_READ_BYTES,
            topics=[
                consumer.FetchRequest.FetchTopic(
                    topic=place.topic,
                    partitions=[
                        consumer.FetchRequest.FetchTopic.FetchPartition(
                            partition=place.partition,
                            fetch_offset=offset,
                            partition_max_bytes=core.MAX_READ_BYTES,
                        )
                    ],
                )
            ],
            max_version=12,  # version 13 names topics by ID
        )
        manager = self._admin._manager  # no public call sends a fetch
        reply = manager.run(manager.send, request, leaders[place.partition])
        partition = reply.responses[0].partitions[0]
        if partition.error_code:
            raise kafka.errors.for_code(partition.error_code)
        return _unpack(place, partition.records or b'', offset)


def _unpack(
    place: kafka.TopicPartition, data: bytes, offset: int
) -> tuple[list[fetcher.ConsumerRecord], int]:
    """Returns the records in the reply to a fetch, and the next offset."""
    batches = fetcher.Fetcher.PartitionRecords(
        offset, place, kafka.record.MemoryRecords(data)
    )
    records: list[fetcher.ConsumerRecord] = []
    size = 0
    for record in batches.record_iterator:
        records.append(record)
        size += len(record.key or b'') + len(record.value or b'')
        if len(records) == core.MAX_RECORDS or size >= core.MAX_READ_BYTES:
            break
    return records, batches.next_fetch_offset


def _pause(until: float) -> None:
    """Waits a moment before Kafka is asked again, or gives up."""
    if time.monotonic() > until:
        raise kafka.errors.KafkaTimeoutError(
            f'Kafka did not finish within {_WAIT_SECONDS} seconds'
        )
    time.sleep(0.05)
