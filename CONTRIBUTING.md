# Contributing

Every change goes through a pull request. A merge to `main` deploys the service
to production, unless it changes only Markdown files or files in `deploy/`.

## Make a change

1. [Install the service](#run-the-service-on-your-machine), its tools and the
   Git hooks, and start Kafka.
2. Change the code and its tests, and [run the tests](#run-the-tests). The
   chapter
   [Rules for agents](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#7adf01fa-080b)
   of the Octopus Documentation has the coding rules, for people too.
3. If users can see the change, raise `version` in `pyproject.toml`, and say in
   the pull request what the documentation has to change.
4. Open a pull request. Write its title as a command, such as "Read a row with
   strong consistency". `main` accepts it once the checks `pytest`, `image`
   and `pre-commit.ci - pr` pass on a branch that is up to date with `main`. The
   deployment does not run the tests again.
5. Merge it, and [check the deployment](deploy/README.md#deploy-and-check).

If the hook detect-secrets flags a value that is not a secret, end the line with
`# pragma: allowlist secret`.

The tests run on a simulated AWS, which does not check rights. If you change what
the service does in AWS or which access a key gives, an administrator of the AWS
account also runs the live tests of the
[SDK](https://github.com/globus-labs/diaspora-event-sdk) against your code. They
then use the real AWS, but a stand-in for Globus. Start `tests/live/service.py`
as its first lines say. Then set the variables that it prints, since the tests
otherwise use production, and run `pytest -m 'live and not slow'` in a checkout
of the SDK.

## Run the service on your machine

You need Python 3.14 and Docker, and no account. The real service then runs on a
real Kafka, with a simulated AWS and a stand-in for Globus.

1. Install the service, its tools and the Git hooks:

    ```bash
    git clone https://github.com/haochenpan/diaspora-service.git
    cd diaspora-service
    python3.14 -m venv .venv
    . .venv/bin/activate
    pip install -r requirements-dev.txt
    pip install --no-deps -e .
    pre-commit install
    ```

2. Start Kafka, and then the service:

    ```bash
    docker compose -f tests/kafka.yml up --detach --wait
    python -m tests.contract.service 8000 127.0.0.1:19092,127.0.0.1:19093
    ```

    The service prints nothing. After a few seconds, <http://127.0.0.1:8000/>
    lists every route.

3. In another shell, create a topic and list your topics. Here, any UUID signs
   you in, and is both your Globus ID and your token. Your default namespace is
   `ns-` and the last 12 characters of that UUID.

    ```bash
    call() {
      curl -sS -H 'Authorization: Bearer 1f0c3a52-8d1b-4c7e-9a44-456789abcdef' "$@"
    }
    call -X PUT http://127.0.0.1:8000/api/v4/topics/ns-456789abcdef.readings
    call http://127.0.0.1:8000/api/v4/topics
    ```

    The first call prints nothing, and the second prints your topic.

Ctrl-C stops the service, which then forgets all namespaces and permissions.
`docker compose -f tests/kafka.yml down --volumes` stops Kafka and deletes the
topics.

## Run the tests

The tests need the Kafka from above, and start the service by themselves:

```bash
pytest -n auto
ruff check
ruff format --check
mypy
```

## Find your way in the code

Start with `web_service/core.py`. The chapter
[Service](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#6b8bfdae-b623) of the
Octopus Documentation says what each file holds. The tests in `tests/contract/`
call every route over HTTP, and describe how the service behaves. The layout of
the repository comes from
[Greg's Python template](https://github.com/gpauloski/python-template).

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
