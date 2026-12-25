"""A fault of Kafka that the contract tests cannot cause."""

import asyncio
from unittest import mock

import httpx
import kafka.errors

from web_service import core, main


def test_permissions_end_even_if_kafka_cannot_delete_the_topic() -> None:
    service = mock.Mock()
    service.namespaces.access.return_value = {'climate': core.Access.OWNER}
    service.topics.delete.side_effect = kafka.errors.KafkaTimeoutError
    app = main.create_app(service.sign_in, service.namespaces, service.topics)

    async def delete_topic() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url='http://service/api/v4',
            headers={'Authorization': 'Bearer alice'},
        ) as client:
            return await client.delete('/topics/climate.readings')

    reply = asyncio.run(delete_topic())
    assert (reply.status_code, reply.json()['code']) == (502, 'UPSTREAM_FAILED')
    service.namespaces.delete.assert_called_once_with('climate.readings')
