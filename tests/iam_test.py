"""The rights in deploy/iam/ are the ones that the code uses, and no more."""

import json
import pathlib
import re
import uuid
from typing import Any

import pytest
from kafka.net import connection

from tests.contract import conftest
from web_service import core, namespaces, topics

_FOLDER = pathlib.Path(__file__).parents[1] / 'deploy' / 'iam'

# What each request to Kafka needs, in the words of Amazon MSK:
# https://kafka.apache.org/38/security/authorization-and-acls/
# https://docs.aws.amazon.com/msk/latest/developerguide/kafka-actions.html
_NEEDS = {
    'MetadataRequest': ['topic DescribeTopic'],
    'ListOffsetsRequest': ['topic DescribeTopic'],
    'CreateTopicsRequest': ['topic CreateTopic'],
    'CreatePartitionsRequest': ['topic AlterTopic'],
    'IncrementalAlterConfigsRequest': [
        'topic DescribeTopicDynamicConfiguration',
        'topic AlterTopicDynamicConfiguration',
    ],
    'DeleteTopicsRequest': ['topic DeleteTopic'],
    'ProduceRequest': ['topic WriteData'],
    'FetchRequest': ['topic ReadData'],
    'FindCoordinatorRequest': ['group DescribeGroup'],
    'OffsetFetchRequest': ['group DescribeGroup', 'topic DescribeTopic'],
    'OffsetCommitRequest': ['group AlterGroup', 'topic ReadData'],
}


def _service_rights(service: str) -> set[str]:
    """Returns the actions on this AWS service, each after its resource."""
    policy = json.loads((_FOLDER / 'service-policy.json').read_text())
    rights = set()
    for statement in policy['Statement']:
        resource = statement['Resource'].split(':')[5]
        for action in statement['Action']:
            prefix, name = action.split(':')
            if prefix == service:
                rights.add(f'{resource} {name}')
    return rights


def test_the_role_allows_what_an_owner_may_do() -> None:
    role = json.loads((_FOLDER / 'kafka-role-policy.json').read_text())
    owner = json.loads(namespaces.policy({'climate': core.Access.OWNER}))
    anyone, namespace = [s['Action'] for s in owner['Statement']]
    assert sorted(role['Statement'][0]['Action']) == sorted(anyone + namespace)


def test_the_service_may_make_its_calls_to_aws() -> None:
    resources = {
        'dynamodb': f'table/{namespaces.TABLE}',
        'sts': 'role/diaspora-kafka-client',
    }
    calls = re.findall(
        r"self\._(dynamodb|sts)\.(?:get_paginator\(')?(\w+)['(]",
        pathlib.Path(namespaces.__file__).read_text(),
    )
    assert _service_rights('dynamodb') | _service_rights('sts') == {
        f'{resources[service]} {call.title().replace("_", "")}'
        for service, call in calls
    }


def test_the_service_may_send_its_requests_to_kafka(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    needed = {'cluster Connect'}
    send: Any = connection.KafkaConnection.send_request

    def note(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        needed.update(_NEEDS[type(request).__name__])
        return send(self, request, *args, **kwargs)

    monkeypatch.setattr(connection.KafkaConnection, 'send_request', note)
    topic = group = f'iam-{uuid.uuid4().hex[:8]}.data'
    part = topics.KafkaTopics(bootstrap_servers=conftest.KAFKA)
    part.create(topic, 1, [])
    part.create(topic, 2, [], core.MIN_RETENTION_MS)
    part.produce(topic, [{'value': b'1', 'partition': 0}])
    part.read(topic, 0, 'earliest')
    part.commit(group, topic, {0: 1})
    part.committed(group, topic)
    part.delete(topic)
    rights = _service_rights('kafka-cluster')
    assert {re.sub('/.* ', ' ', right) for right in rights} == needed
