"""The JSON that the service takes and returns.

Haochen changes this file. Agents write the code behind it.
"""

import base64
from typing import Annotated, Literal, override

import pydantic

from web_service import core

# Kafka's own ranges. A larger number would fail only inside Kafka.
Int32 = Annotated[int, pydantic.Field(ge=0, lt=2**31)]
Int64 = Annotated[int, pydantic.Field(ge=0, lt=2**63)]


class _Base64(pydantic.Base64Encoder):
    """Refuses other characters, which pydantic would leave out."""

    @classmethod
    @override
    def decode(cls, data: bytes) -> bytes:
        return base64.b64decode(data, validate=True)


Bytes = Annotated[bytes, pydantic.EncodedBytes(encoder=_Base64)]


class Body(pydantic.BaseModel):
    """A part of a request. A misspelled field is refused, not ignored."""

    model_config = pydantic.ConfigDict(extra='forbid')


class Namespace(pydantic.BaseModel):
    """A namespace that the caller may use."""

    name: str
    access: core.Access


class NamespacesReply(pydantic.BaseModel):
    """Every namespace that the caller may use."""

    namespaces: list[Namespace]


class TopicRequest(Body):
    """The settings of a topic. One that is left out stays as it is."""

    num_partitions: Annotated[int, pydantic.Field(ge=1)] | None = None
    retention_ms: int | None = pydantic.Field(
        default=None, ge=core.MIN_RETENTION_MS, le=core.MAX_RETENTION_MS
    )
    cleanup_policy: Literal['delete', 'compact'] | None = None


class Topic(pydantic.BaseModel):
    """A topic that the caller may use."""

    name: str
    num_partitions: int
    access: core.Access


class TopicsReply(pydantic.BaseModel):
    """Every topic that the caller may use."""

    topics: list[Topic]


class Partition(pydantic.BaseModel):
    """What one partition of a topic holds."""

    partition: int
    earliest: int
    latest: int  # the offset that the next record gets
    num_records: int


class PartitionsReply(pydantic.BaseModel):
    """What a topic holds."""

    partitions: list[Partition]


class PermissionRequest(Body):
    """What another user may do with a namespace or a topic."""

    access: Literal[core.Access.READ, core.Access.WRITE]


class Permission(pydantic.BaseModel):
    """What one other user may do with a namespace or a topic."""

    user: core.UserId
    access: core.Access


class PermissionsReply(pydantic.BaseModel):
    """The permissions on one namespace or topic."""

    permissions: list[Permission]


class JsonData(Body):
    """A key or a value that is JSON."""

    type: Literal[core.Encoding.JSON]
    data: pydantic.JsonValue


class StringData(Body):
    """A key or a value that is text."""

    type: Literal[core.Encoding.STRING]
    data: str


class BinaryData(Body):
    """A key or a value that is bytes. In JSON they are base64 text."""

    type: Literal[core.Encoding.BINARY]
    data: Bytes


Data = Annotated[
    JsonData | StringData | BinaryData, pydantic.Field(discriminator='type')
]


class Header(Body):
    """A header of a record. Its value is base64 text."""

    name: str
    value: Bytes = b''


class NewRecord(Body):
    """A record to write."""

    value: Data
    key: Data | None = None
    headers: list[Header] = []
    partition: Int32 | None = None
    timestamp: Int64 | None = None  # in milliseconds since 1970


class ProduceRequest(Body):
    """The records to write."""

    records: Annotated[
        list[NewRecord],
        pydantic.Field(min_length=1, max_length=core.MAX_RECORDS),
    ]


class ReadRecord(pydantic.BaseModel):
    """A record that was read."""

    offset: int
    timestamp: int
    key: Data | None
    value: Data | None  # a Kafka client can write a record with no value
    headers: list[Header]


class ReadReply(pydantic.BaseModel):
    """The result of one read."""

    records: list[ReadRecord]
    next_offset: int


class Offset(Body):
    """A place in a topic."""

    partition: Int32
    offset: Int64


class Offsets(Body):
    """Where new records went, or what a group has committed or commits."""

    offsets: list[Offset]


class ErrorReply(pydantic.BaseModel):
    """Why a request failed: a code for programs, a sentence for people."""

    code: core.ErrorCode
    message: str
