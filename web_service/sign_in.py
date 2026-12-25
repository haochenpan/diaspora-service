"""Signing in: who is calling, from Globus."""

from typing import override

import globus_sdk

from web_service import core


class GlobusSignIn(core.SignIn):
    """Asks Globus whose a token is, and whether it is for this service."""

    def __init__(self, client_id: str, client_secret: str) -> None:
        """Takes the Globus client of this service."""
        self._client_id = client_id
        self._globus = globus_sdk.ConfidentialAppAuthClient(
            client_id, client_secret
        )

    @override
    def user(self, token: str) -> core.UserId:
        found = self._globus.oauth2_token_introspect(token)
        if not found['active'] or self._client_id not in found['aud']:
            raise core.ServiceError(
                core.ErrorCode.NOT_SIGNED_IN,
                'The token has expired, or it is not for this service',
            )
        return core.UserId(found['sub'])
