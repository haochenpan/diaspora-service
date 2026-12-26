"""The web service: its routes, its replies to errors, and how it starts."""

import importlib.metadata
import logging
import os
from collections.abc import Awaitable, Callable

import botocore.exceptions
import fastapi
import fastapi.exceptions
import fastapi.responses
import globus_sdk
import kafka.errors

from web_service import bodies, core, namespaces, routes, sign_in, topics

_log = logging.getLogger(__name__)

# Every SDK before 0.6 calls routes that are gone.
_NO_ROUTE = (
    'There is no such route. If you use diaspora-event-sdk, upgrade it to '
    '0.6 or later'
)

# The reply to each error that does not come from the service itself. A number
# is a status of FastAPI. A class also covers its subclasses, unless they have
# a line of their own.
_ERRORS: dict[int | type[Exception], tuple[core.ErrorCode, str]] = {
    400: (core.ErrorCode.INVALID_REQUEST, 'The body is not JSON'),
    401: (core.ErrorCode.NOT_SIGNED_IN, 'The request has no Globus token'),
    404: (core.ErrorCode.NOT_FOUND, _NO_ROUTE),
    405: (core.ErrorCode.NOT_FOUND, _NO_ROUTE),
    413: (
        core.ErrorCode.TOO_LARGE,
        f'The body is over {core.MAX_BODY_BYTES} bytes',
    ),
    UnicodeEncodeError: (
        core.ErrorCode.INVALID_REQUEST,
        'A text has characters that UTF-8 cannot write',
    ),
    globus_sdk.GlobusError: (core.ErrorCode.UPSTREAM_FAILED, 'Globus failed'),
    botocore.exceptions.BotoCoreError: (
        core.ErrorCode.UPSTREAM_FAILED,
        'AWS failed',
    ),
    botocore.exceptions.ClientError: (
        core.ErrorCode.UPSTREAM_FAILED,
        'AWS failed',
    ),
    kafka.errors.KafkaError: (core.ErrorCode.UPSTREAM_FAILED, 'Kafka failed'),
    kafka.errors.UnknownTopicOrPartitionError: (
        core.ErrorCode.NOT_FOUND,
        'The topic or the partition does not exist',
    ),
    kafka.errors.InvalidRecordError: (
        core.ErrorCode.INVALID_REQUEST,
        'The topic is compacted, and takes only records with a key',
    ),
    kafka.errors.UnknownMemberIdError: (
        core.ErrorCode.GROUP_IN_USE,
        'A Kafka client is using the consumer group',
    ),
}


def _reply(code: core.ErrorCode, message: str) -> fastapi.Response:
    reply = fastapi.responses.JSONResponse(
        bodies.ErrorReply(code=code, message=message).model_dump(),
        core.HTTP_STATUS[code],
    )
    if code is core.ErrorCode.NOT_SIGNED_IN:
        reply.headers['WWW-Authenticate'] = 'Bearer'
    return reply


async def _on_refusal(
    _: fastapi.Request, error: core.ServiceError
) -> fastapi.Response:
    return _reply(error.code, str(error))


async def _on_invalid_request(
    _: fastapi.Request, error: fastapi.exceptions.RequestValidationError
) -> fastapi.Response:
    reasons = [
        f'{".".join(map(str, wrong["loc"]))}: {wrong["msg"]}'
        for wrong in error.errors()[:5]  # a body can hold thousands
    ]
    return _reply(core.ErrorCode.INVALID_REQUEST, '; '.join(reasons))


def _handler(
    code: core.ErrorCode, message: str
) -> Callable[[fastapi.Request, Exception], Awaitable[fastapi.Response]]:
    """Returns a handler that gives this reply to an error."""

    async def handle(_: fastapi.Request, error: Exception) -> fastapi.Response:
        if code is core.ErrorCode.UPSTREAM_FAILED:
            # The reply does not say why, since AWS names the account there.
            _log.error(message, exc_info=error)
        return _reply(code, message)

    return handle


async def _limit_body(
    request: fastapi.Request,
    call_next: Callable[[fastapi.Request], Awaitable[fastapi.Response]],
) -> fastapi.Response:
    """Refuses a body that says it is too large, with the JSON of an error.

    The router refuses it too, by its max_body_size, but with plain text. A
    body that does not say its length gets the JSON from the router.
    """
    if int(request.headers.get('Content-Length', 0)) > core.MAX_BODY_BYTES:
        return _reply(*_ERRORS[413])
    return await call_next(request)


def create_app(
    sign_in: core.SignIn, namespaces: core.Namespaces, topics: core.Topics
) -> fastapi.FastAPI:
    """Returns the web service, on top of these three parts."""
    app = fastapi.FastAPI(
        title='Octopus', docs_url='/', redoc_url=None, redirect_slashes=False
    )
    app.state.service = routes.Parts(sign_in, namespaces, topics)
    app.include_router(routes.router)
    app.middleware('http')(_limit_body)
    app.exception_handler(core.ServiceError)(_on_refusal)
    app.exception_handler(fastapi.exceptions.RequestValidationError)(
        _on_invalid_request
    )
    for error, (code, message) in _ERRORS.items():
        app.exception_handler(error)(_handler(code, message))
    return app


def version() -> str:
    """Returns the version, with the commit that the image was built from."""
    commit = os.environ.get('GIT_SHA', 'local')[:12]
    return f'{importlib.metadata.version("diaspora-service")}+{commit}'


def create_production_app() -> fastapi.FastAPI:
    """Returns the web service as the image runs it.

    It reads the settings from the environment, and a missing one stops the
    start. boto3 and kafka-python find the AWS key and the region there too.
    """
    servers = os.environ['DEFAULT_SERVERS']
    app = create_app(
        sign_in.GlobusSignIn(
            os.environ['SERVER_CLIENT_ID'], os.environ['SERVER_SECRET']
        ),
        namespaces.AwsNamespaces(os.environ['KAFKA_ROLE_ARN'], servers),
        topics.KafkaTopics(
            bootstrap_servers=servers,
            security_protocol='SASL_SSL',
            sasl_mechanism='AWS_MSK_IAM',
        ),
    )
    app.version = version()
    return app
