"""The policy of an access key."""

from web_service import core, namespaces


def test_longest_policy_fits_into_the_limit_of_aws() -> None:
    given = {'ns-456789abcdef': core.Access.OWNER}
    for i in range(core.MAX_NAMESPACES - 1):
        given[f'team-{i:027}'] = core.Access.OWNER
    for i in range(core.MAX_SHARED):
        # Not all the same, since each level of access adds a statement.
        access = core.Access.READ if i else core.Access.WRITE
        given[f'team-{i:027}.{"t" * 32}'] = access
    assert len(namespaces.policy(given)) <= 2048
