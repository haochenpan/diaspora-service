"""The service that the contract tests talk to.

    python -m tests.contract.service <port> <addresses of Kafka>

It is the real service on a real Kafka. moto simulates AWS, and the routes
under /globus stand in for Globus. There, the token of a user is their ID.
"""

import base64
import os
import sys
import time
import uuid
from typing import Annotated, Any

import boto3
import fastapi
import kafka
import kafka.errors
import moto
import uvicorn

from web_service import main, namespaces, sign_in, topics

SERVICE_ID = '2b9d2f5c-fa32-45b5-875b-b24cd343b917'
ROLE = 'arn:aws:iam::123456789012:role/kafka'

globus = fastapi.FastAPI()


@globus.post('/v2/oauth2/token/introspect')
async def introspect(token: Annotated[str, fastapi.Form()]) -> dict[str, Any]:
    """Says whose token it is, as Globus does.

    'other:<ID>' is a token for another service, and 'broken:<ID>' fails.
    """
    kind, _, user = token.rpartition(':')
    if kind == 'broken':
        raise fastapi.HTTPException(500)
    try:
        uuid.UUID(user)
    except ValueError:
        return {'active': False}
    audience = str(uuid.uuid4()) if kind == 'other' else SERVICE_ID
    return {'active': True, 'sub': user, 'aud': [audience]}


@globus.post('/v2/oauth2/token')
async def token(
    authorization: Annotated[str, fastapi.Header()],
) -> dict[str, Any]:
    """Signs a client in with its secret, for the SDK.

    The token is the client's ID. Globus can also return tokens for services
    that the request did not name, so this does too.
    """
    given = base64.b64decode(authorization.removeprefix('Basic ')).decode()
    scope = f'https://auth.globus.org/scopes/{SERVICE_ID}/action_all'
    servers = {SERVICE_ID: scope, 'auth.globus.org': 'openid'}
    first, *others = [
        {
            'access_token': given.split(':')[0],
            'expires_in': 172800,
            'resource_server': server,
            'scope': allowed,
            'token_type': 'Bearer',
        }
        for server, allowed in servers.items()
    ]
    return first | {'other_tokens': others}


@globus.get('/v2/oauth2/userinfo')
async def userinfo(
    authorization: Annotated[str, fastapi.Header()],
) -> dict[str, str]:
    """Says who is signed in, for the SDK.

    Globus refuses a token that is only for another service. Here, that is one
    with a colon, such as 'octopus:<ID>'.
    """
    token = authorization.removeprefix('Bearer ')
    if ':' in token:
        raise fastapi.HTTPException(403)
    return {'sub': token}


def create_table() -> None:
    """Creates the table of the service."""
    boto3.client('dynamodb').create_table(
        TableName=namespaces.TABLE,
        KeySchema=[{'AttributeName': 'name', 'KeyType': 'HASH'}],
        AttributeDefinitions=[{'AttributeName': 'name', 'AttributeType': 'S'}],
        BillingMode='PAY_PER_REQUEST',
    )


def _wait_for_groups(servers: list[str]) -> None:
    """Waits for the topic in which a new Kafka keeps committed offsets."""
    with kafka.KafkaAdminClient(bootstrap_servers=servers) as admin:
        while True:
            try:
                admin.list_group_offsets('warm-up')
                break
            except kafka.errors.KafkaError:
                time.sleep(0.2)


if __name__ == '__main__':
    port, servers = int(sys.argv[1]), sys.argv[2]
    url = f'http://127.0.0.1:{port}/globus'
    os.environ['GLOBUS_SDK_SERVICE_URL_AUTH'] = url
    os.environ['AWS_DEFAULT_REGION'] = 'us-east-1'
    os.environ['AWS_ACCESS_KEY_ID'] = 'test'
    os.environ['AWS_SECRET_ACCESS_KEY'] = 'test'
    moto.mock_aws().start()
    create_table()
    _wait_for_groups(servers.split(','))
    app = main.create_app(
        sign_in.GlobusSignIn(SERVICE_ID, 'secret'),
        namespaces.AwsNamespaces(ROLE, servers),
        topics.KafkaTopics(bootstrap_servers=servers.split(',')),
    )
    app.mount('/globus', globus)
    uvicorn.run(app, port=port, log_level='warning', access_log=False)
