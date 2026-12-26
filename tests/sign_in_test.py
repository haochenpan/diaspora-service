"""GlobusSignIn: how often it asks Globus."""

import time
from typing import Any

import globus_sdk
import pytest

from web_service import core, sign_in


def test_globus_is_asked_about_a_token_every_30_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = []

    def introspect(_: Any, token: str) -> dict[str, Any]:
        asked.append(token)
        return {'active': token != 'bad', 'aud': ['octopus'], 'sub': token}

    monkeypatch.setattr(
        globus_sdk.ConfidentialAppAuthClient,
        'oauth2_token_introspect',
        introspect,
    )
    globus = sign_in.GlobusSignIn('octopus', 'secret')

    monkeypatch.setattr(time, 'time', lambda: 30.0)
    assert [globus.user(t) for t in ('ann', 'bob', 'ann')] == [
        'ann',
        'bob',
        'ann',
    ]
    assert asked == ['ann', 'bob']

    monkeypatch.setattr(time, 'time', lambda: 60.0)
    globus.user('ann')
    assert asked == ['ann', 'bob', 'ann']

    for _ in range(2):  # a refusal is not remembered
        with pytest.raises(core.ServiceError):
            globus.user('bad')
    assert asked[3:] == ['bad', 'bad']
