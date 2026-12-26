"""All routes of the HTTP API.

Each one finds out who is calling and what they may use, and then calls the
part that does the work. main.py turns the errors into replies.
"""

import asyncio
import base64
import contextlib
import dataclasses
import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Annotated, Any, Literal

import fastapi
import fastapi.concurrency
import fastapi.security
import pydantic_core
from kafka.consumer import fetcher

from web_service import bodies, core

_POLL_SECONDS = 0.5  # how often a read that waits asks Kafka

router = fastapi.APIRouter(
    prefix='/api/v4',
    max_body_size=core.MAX_BODY_BYTES,
    responses={
        'default': {'model': bodies.ErrorReply, 'description': 'An error'}
    },
)


@dataclasses.dataclass(frozen=True)
class Parts:
    """The three parts of the service. create_app() sets them."""

    sign_in: core.SignIn
    namespaces: core.Namespaces
    topics: core.Topics


# --- What the routes take.


async def _service(request: fastapi.Request) -> Parts:
    service: Parts = request.app.state.service
    return service


Service = Annotated[Parts, fastapi.Depends(_service)]


def _caller(
    service: Service,
    token: Annotated[
        fastapi.security.HTTPAuthorizationCredentials,
        fastapi.Depends(
            fastapi.security.HTTPBearer(description='A Globus token')
        ),
    ],
) -> core.UserId:
    return service.sign_in.user(token.credentials)


Caller = Annotated[core.UserId, fastapi.Depends(_caller)]
Namespace = Annotated[str, fastapi.Path(pattern=core.NAMESPACE_PATTERN)]
Topic = Annotated[str, fastapi.Path(pattern=core.TOPIC_PATTERN)]
Group = Annotated[str, fastapi.Path(pattern=core.GROUP_PATTERN)]


# --- What the routes share.

_changing = asyncio.Lock()


async def _wait_for_turn(_: Caller) -> AsyncIterator[None]:
    """Lets only one change of namespaces, topics and permissions run.

    A route waits for its turn without a thread, so other routes go on. Who is
    calling is known before that.
    """
    async with _changing:
        yield


# With this scope, the turn ends before the reply is sent.
_ONE_AT_A_TIME = [fastapi.Depends(_wait_for_turn, scope='function')]


def _require(
    needed: core.Access, name: str, given: dict[str, core.Access]
) -> None:
    """Refuses a user whose access to a namespace or a topic is too little."""
    access = core.access_to(name, given)
    if access is None:
        raise core.ServiceError(
            core.ErrorCode.NOT_FOUND,
            f'{name} does not exist, or you have no access to it',
        )
    if not access.allows(needed):
        raise core.ServiceError(
            core.ErrorCode.PERMISSION_DENIED,
            f'You need {needed} access to {name}, and have {access}',
        )


def _created(new: bool) -> fastapi.Response:
    return fastapi.Response(status_code=201 if new else 204)


# --- Access keys.


@router.post('/key')
def create_key(caller: Caller, service: Service) -> core.AccessKey:
    """Returns a new access key for Kafka, with the access you have now."""
    return service.namespaces.create_key(caller)


# --- Namespaces.


@router.get('/namespaces')
def list_namespaces(caller: Caller, service: Service) -> bodies.NamespacesReply:
    """Lists the namespaces that you may use."""
    given = service.namespaces.access(caller)
    return bodies.NamespacesReply(
        namespaces=[
            bodies.Namespace(name=name, access=access)
            for name, access in sorted(given.items())
            if '.' not in name
        ]
    )


@router.put(
    '/namespaces/{namespace}', status_code=201, dependencies=_ONE_AT_A_TIME
)
def create_namespace(
    caller: Caller, service: Service, namespace: Namespace
) -> fastapi.Response:
    """Creates a namespace. Answers 204 if you own it already."""
    return _created(service.namespaces.create(namespace, caller))


@router.delete(
    '/namespaces/{namespace}', status_code=204, dependencies=_ONE_AT_A_TIME
)
def delete_namespace(
    caller: Caller, service: Service, namespace: Namespace
) -> None:
    """Deletes an empty namespace and its permissions.

    Your default namespace stays, and only loses its permissions.
    """
    given = service.namespaces.access(caller)
    _require(core.Access.OWNER, namespace, given)
    if any(core.namespace_of(t) == namespace for t in service.topics.all()):
        raise core.ServiceError(
            core.ErrorCode.NAMESPACE_NOT_EMPTY, f'{namespace} still has topics'
        )
    service.namespaces.delete(namespace)


# --- Topics.


@router.get('/topics')
def list_topics(caller: Caller, service: Service) -> bodies.TopicsReply:
    """Lists the topics that you may use."""
    given = service.namespaces.access(caller)
    return bodies.TopicsReply(
        topics=[
            bodies.Topic(name=name, num_partitions=partitions, access=access)
            for name, partitions in sorted(service.topics.all().items())
            if (access := core.access_to(name, given)) is not None
        ]
    )


@router.get('/topics/{topic}')
def describe_topic(
    caller: Caller, service: Service, topic: Topic
) -> bodies.PartitionsReply:
    """Shows what each partition of a topic holds."""
    _require(core.Access.READ, topic, service.namespaces.access(caller))
    return bodies.PartitionsReply(
        partitions=[
            bodies.Partition(
                partition=partition,
                earliest=offsets.start,
                latest=offsets.stop,
                num_records=len(offsets),
            )
            for partition, offsets in service.topics.describe(topic).items()
        ]
    )


@router.put('/topics/{topic}', status_code=201, dependencies=_ONE_AT_A_TIME)
def create_topic(
    caller: Caller,
    service: Service,
    topic: Topic,
    body: bodies.TopicRequest | None = None,
) -> fastapi.Response:
    """Creates a topic, or changes its partitions and settings.

    What is left out stays as it is. Answers 204 if the topic exists already.
    """
    given = service.namespaces.access(caller)
    _require(core.Access.OWNER, topic, given)
    owned = [n for n, access in given.items() if access is core.Access.OWNER]
    settings = (body or bodies.TopicRequest()).model_dump()
    return _created(
        service.topics.create(topic, owned_namespaces=owned, **settings)
    )


@router.delete('/topics/{topic}', status_code=204, dependencies=_ONE_AT_A_TIME)
def delete_topic(caller: Caller, service: Service, topic: Topic) -> None:
    """Deletes a topic with its records, offsets and permissions."""
    _require(core.Access.OWNER, topic, service.namespaces.access(caller))
    service.namespaces.delete(topic)  # first, so no permission outlives it
    service.topics.delete(topic)


# --- Permissions. They have the same routes on namespaces and on topics.


def _add_permission_routes(kind: str, pattern: str) -> None:
    path = f'/{kind}/{{name}}/permissions'
    name_in_path = fastapi.Path(pattern=pattern)

    @router.get(path)
    def list_permissions(
        caller: Caller, service: Service, name: Annotated[str, name_in_path]
    ) -> bodies.PermissionsReply:
        """Lists the users who were given a permission."""
        _require(core.Access.OWNER, name, service.namespaces.access(caller))
        _require_topic(service, name)
        return bodies.PermissionsReply(
            permissions=[
                bodies.Permission(user=user, access=access)
                for user, access in service.namespaces.permissions(name).items()
            ]
        )

    @router.put(path + '/{user}', status_code=201, dependencies=_ONE_AT_A_TIME)
    def share(
        caller: Caller,
        service: Service,
        name: Annotated[str, name_in_path],
        user: uuid.UUID,
        body: bodies.PermissionRequest,
    ) -> fastapi.Response:
        """Gives a permission. Answers 204 if it changes one."""
        _require(core.Access.OWNER, name, service.namespaces.access(caller))
        if str(user) == caller:
            raise core.ServiceError(
                core.ErrorCode.INVALID_REQUEST, f'You own {name} already'
            )
        _require_topic(service, name)
        return _created(
            service.namespaces.share(name, core.UserId(str(user)), body.access)
        )

    @router.delete(
        path + '/{user}', status_code=204, dependencies=_ONE_AT_A_TIME
    )
    def unshare(
        caller: Caller,
        service: Service,
        name: Annotated[str, name_in_path],
        user: uuid.UUID,
    ) -> None:
        """Ends a permission. You can also end one that you were given."""
        if str(user) != caller:
            _require(core.Access.OWNER, name, service.namespaces.access(caller))
        service.namespaces.unshare(name, core.UserId(str(user)))


def _require_topic(service: Parts, name: str) -> None:
    """Refuses a topic that does not exist. A namespace is always fine."""
    if '.' in name:
        service.topics.describe(name)


_add_permission_routes('namespaces', core.NAMESPACE_PATTERN)
_add_permission_routes('topics', core.TOPIC_PATTERN)


# --- Records.


@router.post('/topics/{topic}/records')
def produce(
    caller: Caller, service: Service, topic: Topic, body: bodies.ProduceRequest
) -> bodies.Offsets:
    """Writes records, and returns where each one went."""
    _require(core.Access.WRITE, topic, service.namespaces.access(caller))
    records = [_to_kafka(record) for record in body.records]
    return bodies.Offsets(
        offsets=[
            bodies.Offset(partition=done.partition, offset=done.offset)
            for done in service.topics.produce(topic, records)
        ]
    )


@router.get('/topics/{topic}/partitions/{partition}/records')
async def read(
    caller: Caller,
    service: Service,
    topic: Topic,
    partition: bodies.Int32,
    offset: bodies.Int64 | Literal['earliest', 'latest'] = 'earliest',
    timeout_ms: Annotated[int, fastapi.Query(ge=0, le=core.MAX_TIMEOUT_MS)] = 0,
    value_format: core.Encoding = core.Encoding.JSON,
    timestamp: bodies.Int64 | None = None,
) -> bodies.ReadReply:
    """Reads records from one partition, and waits if there are none yet.

    With a timestamp, the read starts at the first record of that time or
    later, unless offset is a number. Start the next read at next_offset.
    """
    # While it waits, it holds no thread.
    in_thread = fastapi.concurrency.run_in_threadpool
    until = time.monotonic() + timeout_ms / 1000
    given = await in_thread(service.namespaces.access, caller)
    _require(core.Access.READ, topic, given)
    while True:
        records, next_offset = await in_thread(
            service.topics.read, topic, partition, offset, timestamp
        )
        if records or time.monotonic() >= until:
            return await in_thread(
                _to_reply, records, next_offset, value_format
            )
        offset = next_offset  # a number, so the timestamp no longer counts
        await asyncio.sleep(min(_POLL_SECONDS, until - time.monotonic()))


def _to_kafka(record: bodies.NewRecord) -> dict[str, Any]:
    """Returns the arguments of KafkaProducer.send for a record."""
    value = _to_bytes(record.value)
    key = None if record.key is None else _to_bytes(record.key)
    headers = [(header.name, header.value) for header in record.headers]
    size = len(value) + len(key or b'')
    size += sum(len(name.encode()) + len(data) for name, data in headers)
    if size > core.MAX_RECORD_BYTES:
        raise core.ServiceError(
            core.ErrorCode.TOO_LARGE,
            f'A record of {size} bytes is over {core.MAX_RECORD_BYTES}',
        )
    return {
        'value': value,
        'key': key,
        'headers': headers,
        'partition': record.partition,
        'timestamp_ms': record.timestamp,
    }


def _to_bytes(data: bodies.Data) -> bytes:
    match data:
        case bodies.JsonData():
            # The same bytes as from kafka-python's JsonSerializer, so that a
            # key goes to the same partition as from a Kafka client.
            return json.dumps(data.data).encode()
        case bodies.StringData():
            return data.data.encode()
        case bodies.BinaryData():
            return data.data


def _to_reply(
    records: list[fetcher.ConsumerRecord],
    next_offset: int,
    value_format: core.Encoding,
) -> bodies.ReadReply:
    return bodies.ReadReply(
        records=[
            bodies.ReadRecord(
                offset=record.offset,
                timestamp=record.timestamp,
                key=_to_data(record.key, core.Encoding.STRING),
                value=_to_data(record.value, value_format),
                headers=[
                    bodies.Header(
                        name=name, value=base64.b64encode(value or b'')
                    )
                    for name, value in record.headers
                ],
            )
            for record in records
        ],
        next_offset=next_offset,
    )


def _to_data(data: bytes | None, wanted: core.Encoding) -> bodies.Data | None:
    """Returns a key or a value in the wanted encoding, if it fits.

    What is not JSON comes back as text, and what is not text as base64.
    """
    if data is None:
        return None
    if wanted is core.Encoding.JSON:
        with contextlib.suppress(ValueError):
            value = pydantic_core.from_json(data, allow_inf_nan=False)
            return bodies.JsonData(type=core.Encoding.JSON, data=value)
    if wanted is not core.Encoding.BINARY:
        with contextlib.suppress(ValueError):
            return bodies.StringData(
                type=core.Encoding.STRING, data=data.decode()
            )
    return bodies.BinaryData(
        type=core.Encoding.BINARY, data=base64.b64encode(data)
    )


# --- Committed offsets.


@router.get('/consumer-groups/{group}/offsets/{topic}')
def committed(
    caller: Caller, service: Service, group: Group, topic: Topic
) -> bodies.Offsets:
    """Shows the offsets that a consumer group has committed."""
    given = service.namespaces.access(caller)
    _require(core.Access.READ, topic, given)
    _require(core.Access.READ, core.namespace_of(group), given)
    return bodies.Offsets(
        offsets=[
            bodies.Offset(partition=partition, offset=offset)
            for partition, offset in service.topics.committed(
                group, topic
            ).items()
        ]
    )


@router.post('/consumer-groups/{group}/offsets/{topic}', status_code=204)
def commit(
    caller: Caller,
    service: Service,
    group: Group,
    topic: Topic,
    body: bodies.Offsets,
) -> None:
    """Commits offsets: in each partition, that of the next record to read."""
    given = service.namespaces.access(caller)
    _require(core.Access.READ, topic, given)
    _require(core.Access.WRITE, core.namespace_of(group), given)
    offsets = {place.partition: place.offset for place in body.offsets}
    service.topics.commit(group, topic, offsets)
