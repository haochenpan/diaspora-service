"""Namespaces and permissions in DynamoDB, and access keys from AWS STS."""

import json
from typing import override

import boto3

from web_service import core

# A row holds everybody's access to one namespace or topic:
# {'name': 'climate', '<ID of the owner>': 'owner', '<another ID>': 'read'}
TABLE = 'diaspora-names-table'

_READ = ['DescribeTopic', 'ReadData', 'DescribeGroup']
_WRITE = [*_READ, 'WriteData', 'AlterGroup']
_ACTIONS = {
    core.Access.READ: _READ,
    core.Access.WRITE: _WRITE,
    core.Access.OWNER: [
        *_WRITE,
        'DescribeTransactionalId',
        'AlterTransactionalId',
    ],
}


def policy(access: dict[str, core.Access]) -> str:
    """Returns the AWS policy that gives this access in Kafka.

    AWS applies each action only to its own type of resource, so one line is
    enough for the topics, groups and transactional IDs of a namespace.
    """
    kafka = 'arn:aws:kafka:*:*'
    allowed = [(['Connect', 'WriteDataIdempotently'], [f'{kafka}:cluster/*'])]
    for level, actions in _ACTIONS.items():
        names = [name for name, given in access.items() if given is level]
        if names:
            topics = [f'{kafka}:topic/*/{n}' for n in names if '.' in n]
            spaces = [f'{kafka}:*/{n}.*' for n in names if '.' not in n]
            allowed.append((actions, topics + spaces))
    statements = [
        {
            'Effect': 'Allow',
            'Action': [f'kafka-cluster:{action}' for action in actions],
            'Resource': resources,
        }
        for actions, resources in allowed
    ]
    # Without spaces, since AWS allows a policy only 2,048 characters.
    return json.dumps(
        {'Version': '2012-10-17', 'Statement': statements},
        separators=(',', ':'),
    )


class AwsNamespaces(core.Namespaces):
    """Keeps a table in DynamoDB, and gets access keys from AWS STS."""

    def __init__(self, role: str, bootstrap_servers: str) -> None:
        """Takes the AWS role of all access keys, and the addresses of Kafka."""
        self._role = role
        self._bootstrap_servers = bootstrap_servers
        self._sts = boto3.client('sts')
        # The client of a resource takes and returns Python's own types.
        self._dynamodb = boto3.resource('dynamodb').meta.client

    @override
    def create_key(self, user: core.UserId) -> core.AccessKey:
        key = self._sts.assume_role(
            RoleArn=self._role,
            # Always the same, or Kafka refuses a client that renews its key.
            RoleSessionName=user,
            DurationSeconds=core.KEY_SECONDS,
            Policy=policy(self.access(user)),
        )['Credentials']
        return core.AccessKey(
            access_key=key['AccessKeyId'],
            secret_key=key['SecretAccessKey'],
            session_token=key['SessionToken'],
            expires_at=int(key['Expiration'].timestamp()),
            bootstrap_servers=self._bootstrap_servers,
        )

    @override
    def access(self, user: core.UserId) -> dict[str, core.Access]:
        pages = self._dynamodb.get_paginator('scan').paginate(
            TableName=TABLE,
            ConsistentRead=True,
            FilterExpression='attribute_exists(#user)',
            ExpressionAttributeNames={'#user': user},
        )
        rows = [row for page in pages for row in page['Items']]
        given = {str(row['name']): core.Access(str(row[user])) for row in rows}
        return given | {core.default_namespace(user): core.Access.OWNER}

    @override
    def create(self, namespace: str, user: core.UserId) -> bool:
        given = self.access(user)
        if given.get(namespace) is core.Access.OWNER:
            return False
        if namespace == 'amazon' or namespace.startswith('ns-'):
            raise core.ServiceError(
                core.ErrorCode.INVALID_REQUEST,
                f'The name {namespace} is reserved',
            )
        if list(given.values()).count(core.Access.OWNER) >= core.MAX_NAMESPACES:
            raise core.ServiceError(
                core.ErrorCode.LIMIT_EXCEEDED,
                f'You own {core.MAX_NAMESPACES} namespaces, the most allowed',
            )
        try:
            self._dynamodb.put_item(
                TableName=TABLE,
                Item={'name': namespace, user: core.Access.OWNER},
                ConditionExpression='attribute_not_exists(#name)',
                ExpressionAttributeNames={'#name': 'name'},
            )
        except self._dynamodb.exceptions.ConditionalCheckFailedException as e:
            raise core.ServiceError(
                core.ErrorCode.NAMESPACE_TAKEN,
                f'{namespace} belongs to another user',
            ) from e
        return True

    @override
    def delete(self, name: str) -> None:
        self._dynamodb.delete_item(TableName=TABLE, Key={'name': name})

    @override
    def permissions(self, name: str) -> dict[core.UserId, core.Access]:
        row = self._dynamodb.get_item(
            TableName=TABLE, Key={'name': name}, ConsistentRead=True
        ).get('Item', {})
        return {
            core.UserId(field): core.Access(str(value))
            for field, value in row.items()
            if field != 'name' and str(value) != core.Access.OWNER
        }

    @override
    def share(self, name: str, user: core.UserId, access: core.Access) -> bool:
        shared = [
            other
            for other, given in self.access(user).items()
            if given is not core.Access.OWNER
        ]
        if name not in shared and len(shared) >= core.MAX_SHARED:
            raise core.ServiceError(
                core.ErrorCode.LIMIT_EXCEEDED,
                f'{core.MAX_SHARED} namespaces and topics are shared with this '
                'user, the most allowed',
            )
        self._dynamodb.update_item(
            TableName=TABLE,
            Key={'name': name},
            UpdateExpression='SET #user = :access',
            ExpressionAttributeNames={'#user': user},
            ExpressionAttributeValues={':access': access},
        )
        return name not in shared

    @override
    def unshare(self, name: str, user: core.UserId) -> None:
        if user not in self.permissions(name):
            raise core.ServiceError(
                core.ErrorCode.NOT_FOUND,
                f'This user has no permission on {name}',
            )
        self._dynamodb.update_item(
            TableName=TABLE,
            Key={'name': name},
            UpdateExpression='REMOVE #user',
            ExpressionAttributeNames={'#user': user},
        )
