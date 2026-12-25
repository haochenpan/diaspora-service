"""A user of the HTTP API, and the records that the tests write."""

import urllib.parse
import uuid
from typing import Any

import httpx


class User:
    """A user of the HTTP API, with a new Globus ID."""

    def __init__(self, url: str) -> None:
        self.id = str(uuid.uuid4())
        self.namespace = 'ns-' + self.id.replace('-', '')[-12:]
        self.http = httpx.Client(
            base_url=url,
            timeout=60,
            headers={'Authorization': f'Bearer {self.id}'},
        )

    def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        """Returns the status, and the reply or the code of the error."""
        reply = self.http.request(method, path, json=body)
        assert reply.content != b'null'  # no reply has no body
        found: Any = reply.json() if reply.content else None
        if reply.is_error:
            assert set(found) == {'code', 'message'}
            found = found['code']
        return reply.status_code, found

    def get(self, path: str) -> tuple[int, Any]:
        """Reads something."""
        return self.call('GET', path)

    def put(self, path: str, body: Any = None) -> tuple[int, Any]:
        """Creates or changes something."""
        return self.call('PUT', path, body)

    def post(self, path: str, body: Any = None) -> tuple[int, Any]:
        """Does something new each time."""
        return self.call('POST', path, body)

    def delete(self, path: str) -> tuple[int, Any]:
        """Ends something."""
        return self.call('DELETE', path)

    def write(self, topic: str, *values: Any, **more: Any) -> list[Any]:
        """Writes values as JSON, and returns the place of each record."""
        records = [record(v, **more) for v in values]
        status, reply = self.post(
            f'/topics/{topic}/records', {'records': records}
        )
        assert status == 200, reply
        offsets: list[Any] = reply['offsets']
        return offsets

    def read(self, topic: str, partition: int = 0, **query: Any) -> Any:
        """Returns the reply of a read, or fails."""
        path = f'/topics/{topic}/partitions/{partition}/records'
        status, reply = self.get(f'{path}?{urllib.parse.urlencode(query)}')
        assert status == 200, reply
        return reply


def record(value: Any, encoding: str = 'json', **more: Any) -> dict[str, Any]:
    """Returns the body of a record to write."""
    return {'value': {'type': encoding, 'data': value}, **more}


def values(reply: Any) -> list[Any]:
    """Returns the values in the reply of a read."""
    return [r['value']['data'] for r in reply['records']]
