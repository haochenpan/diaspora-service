"""The access keys that AwsNamespaces gets, since moto ignores their policy."""

import json
from unittest import mock

from web_service import core, namespaces

ALICE = core.UserId('1f0c3a52-8d1b-4c7e-9a44-456789abcdef')


def test_longest_policy_fits_into_the_limit_of_aws() -> None:
    given = {'ns-456789abcdef': core.Access.OWNER}
    for i in range(core.MAX_NAMESPACES - 1):
        given[f'team-{i:027}'] = core.Access.OWNER
    for i in range(core.MAX_SHARED):
        # Not all the same, since each level of access adds a statement.
        access = core.Access.READ if i else core.Access.WRITE
        given[f'team-{i:027}.{"t" * 32}'] = access
    assert len(namespaces.policy(given)) <= 2048


def test_key_reaches_only_what_its_user_may_use() -> None:
    given = {
        'climate': core.Access.READ,
        'lab.readings': core.Access.WRITE,
        'ns-456789abcdef': core.Access.OWNER,
    }
    allowed = {
        (name, action)
        for statement in json.loads(namespaces.policy(given))['Statement']
        for name in statement['Resource']
        for action in statement['Action']
    }
    read = ['DescribeTopic', 'ReadData', 'DescribeGroup']
    write = [*read, 'WriteData', 'AlterGroup']
    owner = [*write, 'DescribeTransactionalId', 'AlterTransactionalId']
    expected = {
        'cluster/*': ['Connect', 'WriteDataIdempotently'],
        '*/climate.*': read,
        'topic/*/lab.readings': write,
        '*/ns-456789abcdef.*': owner,
    }
    assert allowed == {
        (f'arn:aws:kafka:*:*:{name}', f'kafka-cluster:{action}')
        for name, actions in expected.items()
        for action in actions
    }


def test_key_gets_the_policy_and_the_name_of_its_user() -> None:
    with mock.patch.object(namespaces, 'boto3') as boto3:
        namespaces.AwsNamespaces('the role', '').create_key(ALICE)
    boto3.client('sts').assume_role.assert_called_once_with(
        RoleArn='the role',
        RoleSessionName=ALICE,
        DurationSeconds=core.KEY_SECONDS,
        Policy=namespaces.policy({'ns-456789abcdef': core.Access.OWNER}),
    )
