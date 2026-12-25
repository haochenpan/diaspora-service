# Contributing

Every change goes through a pull request. A merge to `main` deploys the service
to production, unless it changes only Markdown files or files in `deploy/`.

## Make a change

1. [Set up your machine](README.md#run-it-on-your-machine), and install the Git
   hooks:

    ```bash
    pre-commit install
    ```

2. Change the code and its tests, and [run the tests](README.md#run-the-tests).
   The chapter "Rules for agents" of the
   [Octopus Documentation](https://claude.ai/artifact/14swARMreaRy35FJQxDexK)
   has the coding rules, for people too.
3. If users can see the change, raise `version` in `pyproject.toml`, and correct
   the documentation.
4. Open a pull request. Write its title as a command, such as "Read a row with
   strong consistency". `main` accepts it once the checks `unit / pytest` and
   `pre-commit.ci - pr` pass.
5. Merge it, and [check the deployment](deploy/README.md#deploy-and-check).

If the hook detect-secrets flags a value that is not a secret, end the line with
`# pragma: allowlist secret`.

The simulated AWS does not check rights. If you change what the service does in
AWS or which access a key gives, also run the live tests of the SDK against your
code. The top of `tests/live/service.py` says how. They need an administrator of
the AWS account.

## Ask first

Three places need the agreement of the maintainer, Haochen Pan, before you
change them:

- `web_service/core.py`
- `web_service/bodies.py`
- `tests/contract/`

They say what Octopus promises to its users, and the rest of the code follows
them.

## Change a dependency

`pyproject.toml` names the dependencies. `requirements.txt` locks their versions
for the image, and `requirements-dev.txt` for your machine and the tests.

1. Change `pyproject.toml`.
2. Run the command in the second line of `requirements.txt`, with today's date
   for `--exclude-newer`. It needs [uv](https://docs.astral.sh/uv/). To move
   every package to its newest version, add `--upgrade`.
3. Do the same for `requirements-dev.txt`.

Dependabot proposes updates once a month.
