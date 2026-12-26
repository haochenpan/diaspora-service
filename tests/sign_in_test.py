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

    now = 0
    monkeypatch.setattr(time, 'monotonic', lambda: now)
    assert globus.user('ann') == 'ann'
    assert globus.user('bob') == 'bob'
    now = 29
    assert globus.user('ann') == 'ann'
    assert asked == ['ann', 'bob']
    now = 30
    assert globus.user('ann') == 'ann'
    assert asked == ['ann', 'bob', 'ann']

    for _ in range(2):  # a refusal is not remembered
        with pytest.raises(core.ServiceError):
            globus.user('bad')
    assert asked[3:] == ['bad', 'bad']
