# Run the service on your machine

The contract tests come with a complete Octopus for one machine: the real
service on a real Kafka, with a simulated AWS and a stand-in for Globus. You need
Python 3.14 and Docker, and no account.

## Set up

```bash
git clone https://github.com/haochenpan/diaspora-service.git
cd diaspora-service
python3.14 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
pip install --no-deps -e .
pip install -r requirements-dev.txt -c requirements.txt
```

## Start it

```bash
docker compose -f tests/kafka.yml up --detach --wait
python -m tests.contract.service 8000 127.0.0.1:19092,127.0.0.1:19093
```

The service prints nothing. After a few seconds, <http://127.0.0.1:8000/> lists
every route.

Ctrl-C stops it, and it then forgets all namespaces and permissions. Kafka goes
on and keeps the topics. This command deletes both:

```bash
docker compose -f tests/kafka.yml down --volumes
```

## Call it

The token of a user is their Globus ID, and any UUID is a user. In another shell,
create a topic in the default namespace of a user, write a record and read it:

```bash
API=http://127.0.0.1:8000/api/v4
TOKEN=1f0c3a52-8d1b-4c7e-9a44-456789abcdef
TOPIC=ns-456789abcdef.readings
call() {
  curl -sS -w ' %{http_code}\n' -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' "$@"
}

call -X PUT $API/topics/$TOPIC
call $API/topics/$TOPIC/records \
  -d '{"records": [{"value": {"type": "json", "data": {"t": 21.5}}}]}'
call $API/topics/$TOPIC/partitions/0/records
```

```text
 201
{"offsets":[{"partition":0,"offset":0}]} 200
{"records":[{"offset":0,"timestamp":1798188064613,"key":null,"value":{"type":"json","data":{"t":21.5}},"headers":[]}],"next_offset":1} 200
```

The [spec](https://claude.ai/artifact/14swARMreaRy35FJQxDexK) explains each
route.

## Call it with the SDK

These variables point the `Client` of the SDK, from version 0.6.0, at your
service:

```bash
export DIASPORA_SDK_URL=http://127.0.0.1:8000
export GLOBUS_SDK_SERVICE_URL_AUTH=http://127.0.0.1:8000/globus
export DIASPORA_SDK_CLIENT_ID=1f0c3a52-8d1b-4c7e-9a44-456789abcdef
export DIASPORA_SDK_CLIENT_SECRET=any
```

The SDK's `KafkaProducer` and `KafkaConsumer` do not work here, because they
sign in with AWS and this Kafka has no sign-in.

## Run it with real settings

!!! warning "With the settings of production, the service changes production"
    It creates and deletes the real topics and namespaces of whoever calls it.

Copy `.env.example` to `.env`, which Git ignores, and fill in the settings.
Start the service as the image does, or in the image itself:

```bash
(set -a; . ./.env; exec uvicorn --factory web_service.main:create_production_app --port 8000)
```

```bash
docker build -t diaspora-service -f web_service/Dockerfile .
docker run --rm -p 127.0.0.1:8000:8000 --env-file .env diaspora-service
```

If a setting is missing, the service stops and names it, for example with
`KeyError: 'DEFAULT_SERVERS'`. If it cannot reach Kafka, it stops after 30
seconds with `Unable to bootstrap from` and the addresses.
