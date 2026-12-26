"""The service's fixed core: its names, limits, choices and three parts.

Haochen changes this file. Agents write the code behind it.
"""

import dataclasses
import enum
from collections.abc import Collection
from typing import Any, Literal, NewType, Protocol

from kafka.consumer import fetcher
from kafka.producer import future

# --- Names. A topic or a consumer group is its full name in Kafka, which
# starts with its namespace: 'ns-456789abcdef.readings'.

UserId = NewType('UserId', str)  # a Globus identity ID, in lowercase

_NAMESPACE = r'^[a-z0-9][a-z0-9-]{1,30}[a-z0-9]'
NAMESPACE_PATTERN = _NAMESPACE + '$'
TOPIC_PATTERN = _NAMESPACE + r'\.[A-Za-z0-9][A-Za-z0-9_-]{1,30}[A-Za-z0-9]$'
GROUP_PATTERN = _NAMESPACE + r'\.[A-Za-z0-9_-]{1,128}$'


def default_namespace(user: UserId) -> str:
    """Returns the namespace that every user has from the start."""
    return 'ns-' + user.replace('-', '')[-12:]


def namespace_of(name: str) -> str:
    """Returns the namespace of a topic or a consumer group."""
    return name.split('.')[0]


# --- Limits.

MAX_NAMESPACES = 5  # that one user owns, with the default one
MAX_PARTITIONS = 50  # in all topics that one user owns
MAX_SHARED = 10  # namespaces and topics that others share with one user
MAX_RECORDS = 500  # in one request or one reply
MAX_RECORD_BYTES = 1_000_000  # key, value and headers together
MAX_BODY_BYTES = 4 * 1024 * 1024
MAX_READ_BYTES = 1024 * 1024  # a larger record is returned on its own
MAX_TIMEOUT_MS = 10_000  # that a read waits for a record
KEY_SECONDS = 900  # that an access key lives
MIN_RETENTION_MS = 3_600_000  # an hour
MAX_RETENTION_MS = 2_592_000_000  # 30 days


# --- Choices.


class Access(enum.StrEnum):
    """What a user may do with a namespace or a topic."""

    READ = 'read'
    WRITE = 'write'  # and read
    OWNER = 'owner'  # and write, share, change and delete

    def allows(self, needed: Access) -> bool:
        """Returns whether this access covers the needed one."""
        levels = list(Access)
        return levels.index(self) >= levels.index(needed)


def access_to(name: str, given: dict[str, Access]) -> Access | None:
    """Returns the wider of a user's access to a name and to its namespace."""
    found = [given[n] for n in (name, namespace_of(name)) if n in given]
    return max(found, key=list(Access).index, default=None)


class Encoding(enum.StrEnum):
    """How a key or a value is written in a JSON body."""

    JSON = 'json'
    STRING = 'string'
    BINARY = 'binary'  # base64


class ErrorCode(enum.StrEnum):
    """Every way a route refuses a request or fails."""

    INVALID_REQUEST = 'INVALID_REQUEST'
    NOT_SIGNED_IN = 'NOT_SIGNED_IN'
    PERMISSION_DENIED = 'PERMISSION_DENIED'
    NOT_FOUND = 'NOT_FOUND'
    NAMESPACE_TAKEN = 'NAMESPACE_TAKEN'  # by another user
    NAMESPACE_NOT_EMPTY = 'NAMESPACE_NOT_EMPTY'
    LIMIT_EXCEEDED = 'LIMIT_EXCEEDED'
    GROUP_IN_USE = 'GROUP_IN_USE'  # by a Kafka client
    TOO_LARGE = 'TOO_LARGE'
    UPSTREAM_FAILED = 'UPSTREAM_FAILED'  # Globus, AWS or Kafka


HTTP_STATUS = {
    ErrorCode.INVALID_REQUEST: 400,
    ErrorCode.NOT_SIGNED_IN: 401,
    ErrorCode.PERMISSION_DENIED: 403,
    ErrorCode.NOT_FOUND: 404,
    ErrorCode.NAMESPACE_TAKEN: 409,
    ErrorCode.NAMESPACE_NOT_EMPTY: 409,
    ErrorCode.LIMIT_EXCEEDED: 409,
    ErrorCode.GROUP_IN_USE: 409,
    ErrorCode.TOO_LARGE: 413,
    ErrorCode.UPSTREAM_FAILED: 502,
}


class ServiceError(Exception):
    """A request that the service refuses or cannot finish."""

    def __init__(self, code: ErrorCode, message: str) -> None:
        super().__init__(message)
        self.code = code


# --- The three parts, one for each outside system. They never call each
# other. A route asks SignIn who is calling, asks Namespaces what that user may
# use, and then calls Namespaces or Topics to do the work. A part refuses with
# ServiceError, and lets the errors of its outside system through.


@dataclasses.dataclass(frozen=True)
class AccessKey:
    """What a user's Kafka client needs to connect: a temporary key of AWS."""

    access_key: str
    secret_key: str
    session_token: str
    expires_at: int  # in seconds since 1970, as in globus-sdk
    bootstrap_servers: str


class SignIn(Protocol):
    """Finds out who is calling, from Globus."""

    def user(self, token: str) -> UserId:
        """Returns the user whose Globus token this is."""


class Namespaces(Protocol):
    """Keeps namespaces and permissions, and issues access keys."""

    def create_key(self, user: UserId) -> AccessKey:
        """Returns a new access key, with the access that the user has now.

        It ends by itself after KEY_SECONDS.
        """

    def access(self, user: UserId) -> dict[str, Access]:
        """Returns the user's access to namespaces, and to shared topics.

        It does not list the topics in these namespaces. The user's default
        namespace is always there.
        """

    def create(self, namespace: str, user: UserId) -> bool:
        """Creates a namespace, unless it exists. Returns whether it is new.

        Refuses a reserved name with INVALID_REQUEST, a name of someone else
        with NAMESPACE_TAKEN, and more than MAX_NAMESPACES with LIMIT_EXCEEDED.
        Reserved are 'amazon', which Amazon MSK may use for consumer groups of
        its own, and any name with 'ns-' that is not the user's default one.
        """

    def delete(self, name: str) -> None:
        """Deletes a namespace, with the permissions on it.

        Of a default namespace or a topic, only the permissions end.
        """

    def permissions(self, name: str) -> dict[UserId, Access]:
        """Returns the users who were given a namespace or a topic."""

    def share(self, name: str, user: UserId, access: Access) -> bool:
        """Gives or changes a permission. Returns whether it is new.

        Refuses more than MAX_SHARED for one user with LIMIT_EXCEEDED.
        """

    def unshare(self, name: str, user: UserId) -> None:
        """Ends a permission. Refuses with NOT_FOUND if there is none."""


class Topics(Protocol):
    """Keeps topics, records and committed offsets, in Kafka."""

    def all(self) -> dict[str, int]:
        """Returns every topic, with its number of partitions."""

    def create(
        self,
        topic: str,
        num_partitions: int | None,
        owned_namespaces: Collection[str],
        retention_ms: int | None = None,
        cleanup_policy: Literal['delete', 'compact'] | None = None,
    ) -> bool:
        """Creates or changes a topic. Returns whether it is new.

        Waits until every broker knows the topic with all its partitions.
        Without a number, a new topic gets one partition and an existing one
        stays as it is. The settings work the same way, and their defaults are
        those of the cluster. Refuses fewer partitions than the topic has with
        INVALID_REQUEST, and more than MAX_PARTITIONS for all topics in the
        owned namespaces together with LIMIT_EXCEEDED.
        """

    def delete(self, topic: str) -> None:
        """Deletes a topic, and waits until its name is free again."""

    def describe(self, topic: str) -> dict[int, range]:
        """Returns the offsets that each partition holds."""

    def produce(
        self, topic: str, records: list[dict[str, Any]]
    ) -> list[future.RecordMetadata]:
        """Writes records, and returns where each one went.

        Each record holds arguments of kafka-python's KafkaProducer.send:
        value, key, headers, partition and timestamp_ms. If a partition does
        not exist, no record is written.
        """

    def read(
        self,
        topic: str,
        partition: int,
        offset: int | Literal['earliest', 'latest'],
        timestamp: int | None = None,
    ) -> tuple[list[fetcher.ConsumerRecord], int]:
        """Returns records at once, if any, and the offset to read next.

        If the offset is not a number, a timestamp replaces it. The read then
        starts at the first record of that time or later, or else at the end.
        """

    def committed(self, group: str, topic: str) -> dict[int, int]:
        """Returns the offset of each partition that has a commit."""

    def commit(self, group: str, topic: str, offsets: dict[int, int]) -> None:
        """Commits an offset for each of these partitions.

        If a partition does not exist, nothing is committed.
        """
