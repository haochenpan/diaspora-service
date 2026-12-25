"""Signing in with the real Globus."""

import os

import globus_sdk
import pytest

from web_service import sign_in


@pytest.mark.live
def test_the_token_of_a_client_names_the_client() -> None:
    service, client = os.environ['SERVER_CLIENT_ID'], os.environ['CLIENT_ID']
    globus = globus_sdk.ConfidentialAppAuthClient(
        client, os.environ['CLIENT_SECRET']
    )
    tokens = globus.oauth2_client_credentials_tokens(
        requested_scopes=os.environ['CLIENT_SCOPE']
    )
    # Globus can also return tokens for other services.
    token = tokens.by_resource_server[service]['access_token']
    sign_in_part = sign_in.GlobusSignIn(service, os.environ['SERVER_SECRET'])
    assert sign_in_part.user(token) == client
