"""The rights in deploy/iam/ are the ones that the code uses, and no more."""

import json
import pathlib
import uuid
from typing import Any

import boto3
import moto
import pytest
from kafka.net import connection

from tests.contract import conftest
from web_service import core, namespaces, topics

_FOLDER = pathlib.Path(__file__).parents[1] / 'deploy' / 'iam'
_ROLE = (_FOLDER / 'kafka-role-policy.json').read_text()
_SERVICE = (_FOLDER / 'service-policy.json').read_text()

# What each request to Kafka needs, in the words of Amazon MSK:
# https://kafka.apache.org/38/security/authorization-and-acls/
# https://docs.aws.amazon.com/msk/latest/developerguide/kafka-actions.html
_NEEDS = {
    'InitProducerIdRequest': {'WriteDataIdempotently'},
    'MetadataRequest': {'DescribeTopic'},
    'ListOffsetsRequest': {'DescribeTopic'},
    'CreateTopicsRequest': {'CreateTopic'},
    'CreatePartitionsRequest': {'AlterTopic'},
    'DeleteTopicsRequest': {'DeleteTopic'},
    'ProduceRequest': {'WriteData'},
    'FetchRequest': {'ReadData'},
    'FindCoordinatorRequest': {'DescribeGroup'},
    'OffsetFetchRequest': {'DescribeGroup', 'DescribeTopic'},
    'OffsetCommitRequest': {'AlterGroup', 'ReadData'},
}


def _rights(policy: str, *services: str) -> set[str]:
    """Returns the actions of these AWS services in a policy."""
    actions = [a for s in json.loads(policy)['Statement'] for a in s['Action']]
    return {a for a in actions if a.split(':')[0] in services}


def test_the_role_allows_what_an_owner_may_do() -> None:
    owner = namespaces.policy({'climate': core.Access.OWNER})
    assert _rights(_ROLE, 'kafka-cluster') == _rights(owner, 'kafka-cluster')


def test_the_service_may_make_its_calls_to_aws(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = set()

    def note(model: Any, **_: Any) -> None:
        calls.add(f'{model.service_model.service_name}:{model.name}')

    monkeypatch.setenv('AWS_DEFAULT_REGION', 'us-east-1')
    alice, bob = core.UserId(str(uuid.uuid4())), core.UserId(str(uuid.uuid4()))
    with moto.mock_aws():
        boto3.client('dynamodb').create_table(
            TableName=namespaces.TABLE,
            KeySchema=[{'AttributeName': 'name', 'KeyType': 'HASH'}],
            AttributeDefinitions=[
                {'AttributeName': 'name', 'AttributeType': 'S'}
            ],
            BillingMode='PAY_PER_REQUEST',
        )
        session = boto3.Session()
        session.events.register('before-call', note)
        monkeypatch.setattr(boto3, 'DEFAULT_SESSION', session)
        part = namespaces.AwsNamespaces(
            'arn:aws:iam::123456789012:role/kafka', ''
        )
        part.create('climate', alice)
        part.share('climate', bob, core.Access.READ)
        part.unshare('climate', bob)
        part.delete('climate')
        part.create_key(alice)
    assert _rights(_SERVICE, 'dynamodb', 'sts') == calls


def test_the_service_may_send_its_requests_to_kafka(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    needed = {'Connect'}
    send: Any = connection.KafkaConnection.send_request

    def note(self: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        needed.update(_NEEDS[type(request).__name__])
        return send(self, request, *args, **kwargs)

    monkeypatch.setattr(connection.KafkaConnection, 'send_request', note)
    topic = group = f'iam-{uuid.uuid4().hex[:8]}.data'
    part = topics.KafkaTopics(bootstrap_servers=conftest.KAFKA)
    part.create(topic, 1, [])
    part.create(topic, 2, [])
    part.produce(topic, [{'value': b'1', 'partition': 0}])
    part.read(topic, 0, 'earliest')
    part.commit(group, topic, {0: 1})
    part.committed(group, topic)
    part.delete(topic)
    actions = {f'kafka-cluster:{action}' for action in needed}
    assert _rights(_SERVICE, 'kafka-cluster') == actions
