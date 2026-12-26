"""Signing in: who is calling, from Globus."""

import functools
import time
from typing import override

import globus_sdk
import globus_sdk.transport

from web_service import core


class GlobusSignIn(core.SignIn):
    """Asks Globus whose a token is, and whether it is for this service."""

    def __init__(self, client_id: str, client_secret: str) -> None:
        """Takes the Globus client of this service."""
        # Each retry holds one of the threads that all routes share.
        retries = globus_sdk.transport.RetryConfig(max_retries=1, max_sleep=5)
        self._globus = globus_sdk.ConfidentialAppAuthClient(
            client_id, client_secret, retry_config=retries
        )
        self._remembered = functools.lru_cache(maxsize=1000)(self._introspect)

    @override
    def user(self, token: str) -> core.UserId:
        # Globus stops answering after about 1,000 questions in half a minute.
        # So an answer counts for up to 30 seconds, as in Globus's own toolkit.
        return self._remembered(token, time.monotonic() // 30)

    def _introspect(self, token: str, _period: float) -> core.UserId:
        found = self._globus.oauth2_token_introspect(token)
        if not found['active'] or self._globus.client_id not in found['aud']:
            raise core.ServiceError(
                core.ErrorCode.NOT_SIGNED_IN,
                'The token has expired, or it is not for this service',
            )
        return core.UserId(found['sub'])
