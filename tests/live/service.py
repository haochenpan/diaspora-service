"""The real service on this machine, on the real AWS, for the SDK's live tests.

    AWS_PROFILE=<an administrator> MSK_CLUSTER_NAME=<the cluster's name> \
        DEFAULT_SERVERS=<addresses of Kafka> \
        python -m tests.live.service <port> --run

It has exactly the rights in deploy/iam/, so a missing one shows as an error of
a request. It works for an hour, until the key of its role ends. Without --run
it only prints its steps, and calls nothing.

The names of all that it creates hold the same 8 random characters. It deletes
all of that on Ctrl-C, on SIGTERM and after an error. The stand-in for Globus
of the contract tests signs its two users in, with any client secret.
"""

import contextlib
import functools
import os
import pathlib
import secrets
import signal
import sys
import time
from collections.abc import Callable, Iterator
from typing import Any
from unittest import mock

import boto3
import botocore.exceptions
import kafka
import kafka.errors
import uvicorn

from tests.contract import service as contract
from web_service import core, main, namespaces

RUN = secrets.token_hex(4)
KEY_ROLE = f'octopus-live-keys-{RUN}'
SERVICE_ROLE = f'octopus-live-service-{RUN}'
TABLE = f'octopus-live-names-{RUN}'
# Their default namespaces are ns-<RUN>0001 and ns-<RUN>0002.
USERS = [core.UserId(f'00000000-0000-4000-8000-{RUN}{n:04}') for n in (1, 2)]

_IAM = pathlib.Path(__file__).parents[2] / 'deploy' / 'iam'
_WAIT_SECONDS = 180  # for the new roles


def _step(what: str, do: Callable[..., None], *args: Any) -> None:
    """Prints a step, and takes it if --run is given."""
    print(what, flush=True)
    if '--run' in sys.argv:
        do(*args)


@functools.cache
def _account() -> str:
    return boto3.client('sts').get_caller_identity()['Account']


def _arn(role: str) -> str:
    return f'arn:aws:iam::{_account()}:role/{role}'


def _policy(file: str) -> str:
    """Returns a policy of deploy/iam/ with the names of this run."""
    names = {
        # Of all topics and groups, only those of this run.
        '<cluster-uuid>/*': f'*/*-{RUN}*',
        '<cluster-uuid>': '*',
        '<cluster-name>': os.environ['MSK_CLUSTER_NAME'],
        '<region>': os.environ['AWS_DEFAULT_REGION'],
        '<account-id>': _account(),
        'diaspora-kafka-client': KEY_ROLE,
        'diaspora-names-table': TABLE,
        # Production's service is this user of AWS, and here it is a role. The
        # root stands for the whole account, so the role can give out keys only
        # if its own policy allows it.
        'user/diaspora-service/diaspora-web-service-container': 'root',
    }
    policy = (_IAM / file).read_text()
    for name, value in names.items():
        policy = policy.replace(name, value)
    return policy


def _create_role(role: str, file: str) -> None:
    iam: Any = boto3.resource('iam')
    iam.create_role(
        RoleName=role,
        Description='A live test of Octopus. Safe to delete.',
        AssumeRolePolicyDocument=_policy('kafka-role-trust-policy.json'),
    )
    iam.RolePolicy(role, 'rights').put(PolicyDocument=_policy(file))


def _delete_roles() -> None:
    iam: Any = boto3.resource('iam')
    for role in iam.roles.all():
        if role.name in (KEY_ROLE, SERVICE_ROLE):
            for policy in role.policies.all():
                policy.delete()
            role.delete()


def _create_table() -> None:
    namespaces.TABLE = TABLE
    contract._create_table()


def _delete_table() -> None:
    for table in boto3.resource('dynamodb').tables.all():
        if table.name == TABLE:
            table.wait_until_exists()  # AWS cannot delete it before
            table.delete()
            table.wait_until_not_exists()


def _kafka() -> kafka.KafkaAdminClient:
    """Signs in to Kafka with the key of AWS that boto3 finds too."""
    return kafka.KafkaAdminClient(
        bootstrap_servers=os.environ['DEFAULT_SERVERS'],
        security_protocol='SASL_SSL',
        sasl_mechanism='AWS_MSK_IAM',
    )


def _delete_topics() -> None:
    with _kafka() as admin:
        admin.delete_topics([t for t in admin.list_topics() if f'-{RUN}' in t])
        while any(f'-{RUN}' in t for t in admin.list_topics()):
            time.sleep(1)


def _print_left() -> None:
    iam: Any = boto3.resource('iam')
    names = [role.name for role in iam.roles.all()]
    names += [table.name for table in boto3.resource('dynamodb').tables.all()]
    print('Left in AWS:', [name for name in names if RUN in name], flush=True)
    with _kafka() as admin:
        names = admin.list_topics()
        names += [group['group_id'] for group in admin.list_groups()]
    print('Left in Kafka:', [name for name in names if RUN in name])


@contextlib.contextmanager
def _signed_in(
    access_key: str, secret_key: str, session_token: str
) -> Iterator[None]:
    """Makes boto3 and kafka-python use this key of AWS for a while."""
    key = {
        'AWS_ACCESS_KEY_ID': access_key,
        'AWS_SECRET_ACCESS_KEY': secret_key,
        'AWS_SESSION_TOKEN': session_token,
    }
    with (
        mock.patch.dict(os.environ, key),
        mock.patch.object(boto3, 'DEFAULT_SESSION', None),
    ):
        yield


def _key_of_the_service() -> tuple[str, str, str]:
    """Returns a key of the service's role, for an hour.

    AWS needs seconds until new roles work everywhere. So this first goes the
    whole way, again until it works: the service's role signs in to Kafka, and
    gives out an access key, which signs in to Kafka too.
    """
    until = time.monotonic() + _WAIT_SECONDS
    while True:
        try:
            found = boto3.client('sts').assume_role(
                RoleArn=_arn(SERVICE_ROLE), RoleSessionName='octopus-live'
            )['Credentials']
            key = (
                found['AccessKeyId'],
                found['SecretAccessKey'],
                found['SessionToken'],
            )
            with _signed_in(*key):
                _kafka().close()
                part = namespaces.AwsNamespaces(_arn(KEY_ROLE), '')
                user = part.create_key(USERS[0])
            with _signed_in(
                user.access_key, user.secret_key, user.session_token
            ):
                _kafka().close()
            return key
        except botocore.exceptions.ClientError, kafka.errors.KafkaError:
            if time.monotonic() > until:
                raise
            time.sleep(2)


def _serve(port: int) -> None:
    os.environ['KAFKA_ROLE_ARN'] = _arn(KEY_ROLE)
    with _signed_in(*_key_of_the_service()):
        app = main.create_production_app()
        app.mount('/globus', contract.globus)
        print('The service is ready. Ctrl-C ends it.', flush=True)
        uvicorn.run(app, port=port, log_level='warning', access_log=False)


def _main() -> None:
    port = int(sys.argv[1])
    url = f'http://127.0.0.1:{port}'
    os.environ |= {
        'AWS_DEFAULT_REGION': 'us-east-1',
        'GLOBUS_SDK_SERVICE_URL_AUTH': f'{url}/globus',
        'SERVER_CLIENT_ID': contract.SERVICE_ID,
        'SERVER_SECRET': 'any',  # pragma: allowlist secret
    }
    signal.signal(signal.SIGTERM, lambda *_: sys.exit())
    with contextlib.ExitStack() as end:
        # What end holds runs when the block ends, the last one first, and also
        # if another one fails.
        end.callback(_step, 'Ask AWS and Kafka what is left.', _print_left)
        end.callback(_step, 'Delete both roles.', _delete_roles)
        for role, file in {
            KEY_ROLE: 'kafka-role-policy.json',
            SERVICE_ROLE: 'service-policy.json',
        }.items():
            what = f'Create the role {role}, with the rights in {file}.'
            _step(what, _create_role, role, file)
        end.callback(_step, 'Delete the table.', _delete_table)
        _step(f'Create the table {TABLE}.', _create_table)
        end.callback(
            _step, f'Delete the topics with -{RUN} in the name.', _delete_topics
        )
        _step(
            f'Serve {url} with the rights of {SERVICE_ROLE}, once AWS lets it '
            f'work. For the live tests of the SDK:\n'
            f'  export DIASPORA_SDK_URL={url}\n'
            f'  export GLOBUS_SDK_SERVICE_URL_AUTH={url}/globus\n'
            f'  export DIASPORA_SDK_CLIENT_ID={USERS[0]}\n'
            f'  export DIASPORA_SDK_CLIENT_SECRET=any\n'
            f'  export DIASPORA_SDK_CLIENT_ID_2={USERS[1]}\n'
            f'  export DIASPORA_SDK_CLIENT_SECRET_2=any',
            _serve,
            port,
        )


if __name__ == '__main__':
    _main()
