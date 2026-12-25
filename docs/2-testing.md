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

The simulated AWS does not check rights. Only the live tests of the
[SDK](https://github.com/globus-labs/diaspora-event-sdk) show that one user's
access key does not reach the topics of another.

## What runs on GitHub

| Workflow | When | What it does |
| --- | --- | --- |
| `tests.yml`, job `unit` | Pull requests, pushes to `main`, every night | Checks the style, the types and the length, and runs the tests |
| `tests.yml`, job `live` | Pushes to `main`, every night | The live tests |
| `image.yml` | Pull requests | Builds the image, and starts it without settings |
| `docs.yml` | Pull requests, pushes to `main` | Builds this site, and publishes it from `main` |
| `deployment.yml` | Pushes to `main` that change code | Runs `unit` again, then [deploys](3-deploying.md) |
