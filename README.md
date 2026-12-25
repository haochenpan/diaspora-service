# Octopus web service

[![Tests](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml)
[![Deployment](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml)

Octopus is the event fabric of the
[Diaspora project](https://diaspora-project.github.io/). Scientific programs
write records, such as a sensor reading or the state of a job, to named topics
in the cloud. Other programs read them from anywhere, at once or days later.
This repository holds the web service of Octopus. It creates the topics in a
Kafka cluster, shares them between users, and writes and reads records over HTTP.

**[Octopus Documentation](https://claude.ai/artifact/14swARMreaRy35FJQxDexK)**
says how to use Octopus, how it works, and how it runs in production. To use it
from Python, install the
[Diaspora Event SDK](https://github.com/globus-labs/diaspora-event-sdk).

## Run it on your machine

You need Python 3.14 and Docker, and no account. The real service then runs on a
real Kafka, with a simulated AWS and a stand-in for Globus, which signs users
in.

1. Install the service and its tools:

    ```bash
    git clone https://github.com/haochenpan/diaspora-service.git
    cd diaspora-service
    python3.14 -m venv .venv
    . .venv/bin/activate
    pip install -r requirements-dev.txt
    pip install --no-deps -e .
    ```

2. Start Kafka, and then the service:

    ```bash
    docker compose -f tests/kafka.yml up --detach --wait
    python -m tests.contract.service 8000 127.0.0.1:19092,127.0.0.1:19093
    ```

    The service prints nothing. After a few seconds,
    <http://127.0.0.1:8000/> lists every route.

3. In another shell, create a topic, write a record and read it. Here, any UUID
   signs you in, and is both your Globus ID and your token. The name of a topic
   starts with a namespace, and yours is `ns-` and the last 12 characters of
   that UUID:

    ```bash
    API=http://127.0.0.1:8000/api/v4
    TOPIC=ns-456789abcdef.readings
    call() {
      curl -sS -w ' %{http_code}\n' -H 'Content-Type: application/json' \
        -H 'Authorization: Bearer 1f0c3a52-8d1b-4c7e-9a44-456789abcdef' "$@"
    }

    call -X PUT $API/topics/$TOPIC
    call $API/topics/$TOPIC/records \
      -d '{"records": [{"value": {"type": "json", "data": {"t": 21.5}}}]}'
    call $API/topics/$TOPIC/partitions/0/records
    ```

    It prints each reply with its status:

    ```text
     201
    {"offsets":[{"partition":0,"offset":0}]} 200
    {"records":[{"offset":0,"timestamp":1798188064613,"key":null,"value":{"type":"json","data":{"t":21.5}},"headers":[]}],"next_offset":1} 200
    ```

Ctrl-C stops the service, which then forgets all namespaces and permissions.
Kafka goes on running with the topics. This command deletes them and stops Kafka:

```bash
docker compose -f tests/kafka.yml down --volumes
```

## Run the tests

The tests need the Kafka from above, and start the service by themselves:

```bash
pytest
ruff check
ruff format --check
mypy
```

`pytest -n auto` is faster. The tests in `tests/live/` need the real AWS and
Globus, so `pytest` leaves them out.

## Find your way in the code

| Path | What it holds |
| --- | --- |
| `web_service/routes.py` | The routes, which call the next three files |
| `web_service/sign_in.py` | Who is calling, from Globus |
| `web_service/namespaces.py` | Namespaces, permissions and access keys, in AWS |
| `web_service/topics.py` | Topics, records and offsets, in Kafka |
| `web_service/core.py` | The names, limits and error codes, and the interfaces of `sign_in.py`, `namespaces.py` and `topics.py` |
| `web_service/bodies.py` | The JSON of requests and replies |
| `web_service/main.py` | The start of the service, its settings, and the replies to errors |
| `tests/contract/` | Tests of every route over HTTP. They describe how the service behaves. |
| `deploy/` | What production needs: the runbook, the rights in AWS, and the script of the Kafka console |

Start with `core.py`. To change the service, read
[CONTRIBUTING.md](CONTRIBUTING.md). To look after it in production, read the
[runbook](deploy/README.md).

The layout of this repository comes from
[Greg's Python template](https://github.com/gpauloski/python-template).
