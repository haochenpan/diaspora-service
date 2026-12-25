# Test the service

[Set up your machine](1-running.md#set-up) first, and start Kafka:

```bash
docker compose -f tests/kafka.yml up --detach --wait
```

## Run the tests

```bash
pytest
```

The tests start the service by themselves. `pytest -n auto` runs them on all
cores. For a Kafka at other addresses, set `TEST_KAFKA`, for example to
`127.0.0.1:29092,127.0.0.1:29093`. It needs two brokers, with the settings in
`tests/kafka.yml`.

| Tests | What they check |
| --- | --- |
| `tests/contract/` | Every route, over HTTP. They describe how the service behaves, and stay the same when the code behind it changes. |
| `tests/iam_test.py` | The policies in `deploy/iam/` give exactly the rights that the code uses. |
| `tests/namespaces_test.py` | The longest policy of an access key fits into the limit of AWS. |
| `tests/topics_test.py` | Two faults of kafka-python stay away that no route can show. |
| `tests/live/` | Signing in with the real Globus. `pytest` leaves them out. |

## Check the style and the types

```bash
ruff check
ruff format --check
mypy
```

CI also refuses more than 2,000 lines in `web_service/`.

## Run the live tests

```bash
pytest -m live
```

They sign in as a Globus client. `CLIENT_ID`, `CLIENT_SECRET` and `CLIENT_SCOPE`
name that client and the scope of the service. `SERVER_CLIENT_ID` and
`SERVER_SECRET` are [settings of the service](3-deploying.md#settings).

## Test on the real AWS

The simulated AWS does not check rights. So the live tests of the
[SDK](https://github.com/globus-labs/diaspora-event-sdk) run against a service on
your machine that uses the real AWS and the real cluster. Start it with an
administrator's credentials:

```bash
AWS_PROFILE=<an administrator> MSK_CLUSTER_NAME=<name> DEFAULT_SERVERS=<addresses> \
  python -m tests.live.service 8000 --run
```

It creates two roles with the rights in `deploy/iam/` and a table, all with names of
their own, and uses only topics of its own. It works for an hour. Ctrl-C deletes
everything that it created, and it then prints what is left. Without `--run`, it only
prints its steps.

Set the variables that it prints, and run this in a checkout of the SDK. It takes
less than a minute:

```bash
pytest -m 'live and not slow'
```

The test marked `slow` keeps Kafka clients open for 20 minutes, longer than an
access key lives.

## What runs on GitHub

| Workflow | When | What it does |
| --- | --- | --- |
| `tests.yml`, job `unit` | Pull requests, pushes to `main`, every night | Checks the style, the types and the length, and runs the tests |
| `tests.yml`, job `live` | Pushes to `main`, every night | The live tests |
| `image.yml` | Pull requests | Builds the image, and starts it without settings |
| `docs.yml` | Pull requests, pushes to `main` | Builds this site, and publishes it from `main` |
| `deployment.yml` | Pushes to `main` that change code | Runs `unit` again, then [deploys](3-deploying.md) |
