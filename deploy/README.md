# Runbook

These are the commands for whoever looks after Octopus in production. The
chapter "Operations" of the
[Octopus Documentation](https://claude.ai/artifact/14swARMreaRy35FJQxDexK)
explains what runs where, how a deployment works, and how to go back.

You need bash or zsh, `jq`, the GitHub CLI in a checkout of this repository, and
the AWS CLI with an administrator's credentials. The AWS commands were tried on a
simulated AWS, and not yet on the real one.

## Deploy and check

A merge to `main` that changes code deploys by itself. Then skip the first
command.

1. Deploy `main`, and wait:

    ```bash
    gh workflow run deployment.yml --ref main
    gh run list --workflow deployment.yml --limit 3
    gh run watch <run-id> --exit-status
    ```

    Your run is the newest one, and it is not `completed`. If it is missing,
    list the runs again.

2. Compare the version with the commit that you deployed:

    ```bash
    curl -sS https://diaspora-web-service.qpp943wkvr7b2.us-east-1.cs.amazonlightsail.com/openapi.json |
      jq -r .info.version
    ```

    It prints a number and the first 12 characters of the commit, such as
    `0.10.0+a0f5e60d1c2b`.

3. Write two records and read them, since the page of the service also opens
   without AWS and Kafka. Run this in Python, with the
   [SDK](https://github.com/globus-labs/diaspora-event-sdk):

    ```python
    from diaspora_event_sdk import Client, KafkaProducer

    client = Client()
    topic = f'{client.namespace}.deploy-check'
    client.create_topic(topic)
    client.produce(topic, 'over HTTP')
    with KafkaProducer() as producer:
        producer.send(topic, 'over Kafka').get(30)
    print([record.value for record in client.read(topic, 0)[0]])
    client.delete_topic(topic)
    ```

    It prints `['over HTTP', 'over Kafka']`.

If the run fails, the old version still answers. If it fails while it waits for
the deployment to become active, read the log. Its last line names a missing
setting, or the addresses of Kafka that did not answer.

## Read the log

The log holds the start of the service and its errors, but no requests.
Lightsail keeps it for three days. This function prints everything since a time
in UTC, for example with `service_log 2026-12-26T07:00:00Z`:

```bash
service_log() {
  local page next token=()
  while :; do
    page=$(aws lightsail get-container-log --region us-east-1 \
      --service-name diaspora-web-service --container-name flask \
      --start-time "$1" "${token[@]}" --output json) || return
    jq -r '.logEvents[] | "\(.createdAt) \(.message)"' <<< "$page"
    next=$(jq -r '.nextPageToken // empty' <<< "$page")
    if [ -z "$next" ] || jq -e '.logEvents == []' <<< "$page" > /dev/null; then
      return
    fi
    token=(--page-token "$next")
  done
}
```

## Find the cause of a 502

A user who gets 502 sees only `Globus failed`, `AWS failed` or `Kafka failed`.
The log has the same words, and below them the error:

```bash
service_log 2026-12-26T07:00:00Z | grep -E '(Globus|AWS|Kafka) failed$|(Error|Exception): '
```

| Words | The error has | What to do |
| --- | --- | --- |
| `Globus failed` | `401` | Globus refuses `SERVER_SECRET`. [Replace it](#replace-the-globus-secret). |
| `Globus failed` | Anything else | Globus is down, or cannot be reached. Wait. |
| `AWS failed` | `AccessDenied` | The service lacks a right, or the role does not trust its AWS user. [Give the rights](#change-the-rights-in-aws) again. |
| `AWS failed` | `UnrecognizedClientException` or `InvalidClientTokenId` | The AWS key of the service is inactive or deleted. [Replace it](#replace-the-aws-key). |
| `Kafka failed` | `ClusterAuthorizationFailedError` | The service lacked `WriteDataIdempotently` when it started. It asks only once, and refuses every write from then on. Give the rights again, wait a minute, and [deploy](#deploy-and-check). |
| `Kafka failed` | `TopicAuthorizationFailedError` or `GroupAuthorizationFailedError` | The service lacks a right on topics or groups. Give the rights again. |
| `Kafka failed` | Anything else, such as `KafkaTimeoutError`, `InvalidReplicationFactorError` or `Kafka did not finish within 30 seconds` | A broker is down or slow. [Wait for it](#wait-for-a-broker). |

A 500 is a mistake in the code of the service. The log has it after
`Exception in ASGI application`.

## Wait for a broker

Amazon
[updates the two brokers](https://docs.aws.amazon.com/msk/latest/developerguide/patching-impact.html)
one at a time. While one is down, reading works, but writing records, committing
offsets and creating topics get 502. This ends by itself a few seconds after the
broker is back. An update has the type `SECURITY_PATCHING` in this list:

```bash
CLUSTER_ARN=$(aws kafka list-clusters-v2 --region us-east-1 \
  --cluster-name-filter diaspora --query 'ClusterInfoList[0].ClusterArn' --output text)
aws kafka list-cluster-operations-v2 --region us-east-1 --cluster-arn "$CLUSTER_ARN" \
  --query 'ClusterOperationInfoList[].[OperationType,OperationState,StartTime,EndTime]' \
  --output table
```

If only creating and deleting topics stalls, and both brokers run, look at their
[CPU credits](#look-after-the-kafka-console).

## Replace the AWS key

An AWS user can have two keys, so the old one works until the service has the new
one.

1. Show the key that the service uses now, and then all keys of its user. If there
   are two, delete the other one, as in step 5.

    ```bash
    SERVICE_USER=diaspora-web-service-container
    aws lightsail get-container-services --region us-east-1 \
      --service-name diaspora-web-service --output text \
      --query 'containerServices[0].currentDeployment.containers.flask.environment.AWS_ACCESS_KEY_ID'
    aws iam list-access-keys --user-name $SERVICE_USER \
      --query 'AccessKeyMetadata[].[AccessKeyId,Status,CreateDate]' --output text
    ```

2. Create a key and store it. Nothing prints it.

    ```bash
    key=$(aws iam create-access-key --user-name $SERVICE_USER \
      --query 'AccessKey.[AccessKeyId,SecretAccessKey]' --output text)
    cut -f1 <<< "$key" | tr -d '\n' | gh secret set DOCKER_AWS_ACCESS_KEY_ID
    cut -f2 <<< "$key" | tr -d '\n' | gh secret set DOCKER_AWS_SECRET_ACCESS_KEY
    unset key
    ```

3. [Deploy and check](#deploy-and-check).
4. Turn the old key off, and check again. `--status Active` turns it back on.

    ```bash
    aws iam update-access-key --user-name $SERVICE_USER \
      --access-key-id <old-key-id> --status Inactive
    ```

5. A few days later, delete it:

    ```bash
    aws iam delete-access-key --user-name $SERVICE_USER --access-key-id <old-key-id>
    ```

## Replace the Globus secret

1. In the [developer settings of Globus](https://app.globus.org/settings/developers),
   open the client whose ID is `SERVER_CLIENT_ID`, and add a client secret. Keep
   the client itself, since the token of every user is for its ID.
2. Store the secret. The command asks for it.

    ```bash
    gh secret set DOCKER_SERVER_SECRET
    ```

3. [Deploy and check](#deploy-and-check).
4. Delete the old secret in Globus.

## Change the rights in AWS

`deploy/iam/` holds three policies: the rights of the service's AWS user, the
rights of the role that all access keys come from, and who may use that role.
After a change there, give them to AWS from the root of the repository:

1. Fill in the account and the cluster, and look at the result:

    ```bash
    CLUSTER_ARN=$(aws kafka list-clusters-v2 --region us-east-1 \
      --cluster-name-filter diaspora --query 'ClusterInfoList[0].ClusterArn' --output text)
    IFS=:/ read -r _ _ _ REGION ACCOUNT_ID _ CLUSTER_NAME CLUSTER_UUID <<< "$CLUSTER_ARN"
    render() {
      sed -e "s/<region>/$REGION/g" -e "s/<account-id>/$ACCOUNT_ID/g" \
        -e "s/<cluster-name>/$CLUSTER_NAME/g" -e "s/<cluster-uuid>/$CLUSTER_UUID/g" "$1"
    }
    render deploy/iam/service-policy.json | grep arn:
    ```

    It prints five ARNs. Go on only if each one names the account, and the last
    three name the cluster.

2. Replace the three policies in AWS:

    ```bash
    aws iam put-user-policy --user-name diaspora-web-service-container \
      --policy-name diaspora-web-service \
      --policy-document "$(render deploy/iam/service-policy.json)"
    aws iam put-role-policy --role-name diaspora-kafka-client \
      --policy-name diaspora-kafka-client \
      --policy-document "$(render deploy/iam/kafka-role-policy.json)"
    aws iam update-assume-role-policy --role-name diaspora-kafka-client \
      --policy-document "$(render deploy/iam/kafka-role-trust-policy.json)"
    ```

    The commands print nothing. To undo them, run them again with the files of
    the commit before.

## Change a limit

The limits are constants in `web_service/core.py`, which needs the
[maintainer's agreement](../CONTRIBUTING.md#ask-first). Change the constant, the
contract test that counts up to it, and the table in the documentation. Some have
a limit of their own:

| Constant | How far it can go |
| --- | --- |
| `MAX_NAMESPACES`, `MAX_SHARED` | One of them can grow by one, since AWS allows the policy of an access key 2,048 characters. `tests/namespaces_test.py` fails if it gets too long. |
| `MAX_PARTITIONS` | Amazon [recommends](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html) at most 300 partitions on a broker of the type `kafka.t3.small`. Both copies of a partition count. |
| `MAX_RECORD_BYTES` | 1,048,576 with everything that Kafka adds. For more, also give the producer in `topics.py` a larger `max_request_size`. The cluster takes 8 MiB. |
| `KEY_SECONDS` | 900 is the least that AWS allows, and 3,600 the most that the role allows. |

## Change a setting

Each deployment gives the service its settings from the secrets and variables of
this repository. So a new value works from the next deployment.

| Setting | Where it comes from |
| --- | --- |
| `SERVER_CLIENT_ID`, `SERVER_SECRET` | The secrets `DOCKER_SERVER_CLIENT_ID` and `DOCKER_SERVER_SECRET` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The secrets `DOCKER_AWS_ACCESS_KEY_ID` and `DOCKER_AWS_SECRET_ACCESS_KEY` |
| `AWS_DEFAULT_REGION` | The secret `DOCKER_AWS_ACCOUNT_REGION` |
| `DEFAULT_SERVERS` | The secret `DOCKER_DEFAULT_SERVERS` |
| `KAFKA_ROLE_ARN` | The variable `KAFKA_ROLE_ARN` |

The service never gets the other secrets. The workflow signs in to AWS with
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, and the nightly test signs in
with `DOCKER_CLIENT_ID`, `DOCKER_CLIENT_SECRET` and `DOCKER_CLIENT_SCOPE`.

To add a setting, change `web_service/main.py`, `deployment.yml` and
`.env.example`.

Keep the scale of the container service at 1. Two containers do not see each
other's lock, so two users could get the same namespace, or go over a limit.

## Look after the Kafka console

The console is Kafbat UI on the Lightsail instance `kafbat-ui`.
`kafka-console.sh` is the launch script for a new instance, with Ubuntu 24.04 and
1 GB of memory. The login and the AWS key in it are masked, so fill them in first.

To upgrade the console:

1. Connect to the instance from the Lightsail console. Its user is `bitnami`.
2. Back up the compose file, put the tag of the
   [new release](https://github.com/kafbat/kafka-ui/releases) into its `image:`
   line, and restart:

    ```bash
    cd /srv/docker
    sudo cp -p docker-compose.yml docker-compose.yml.bak
    sudoedit docker-compose.yml
    sudo docker-compose pull
    sudo docker-compose up -d
    ```

3. Wait two minutes, and check that `sudo docker ps` shows the new tag and that
   the login page opens. To go back, restore `docker-compose.yml.bak`, and run
   the last two commands again.
4. Change the tag in `kafka-console.sh` too.

After any change to the console, watch the CPU credits of the brokers. A broker
of the type `kafka.t3.small` earns 24 credits an hour, holds at most 576, and
slows down when they are spent. Each refresh of the console reads every topic,
partition and consumer group. In October 2026 a refresh every 30 seconds used up
the credits of one broker, and creating and deleting topics stalled. So the
script sets `KAFKA_UPDATE_METRICS_RATE_MILLIS` to 5 minutes.

The metric is `CPUCreditBalance` in CloudWatch, in the namespace `AWS/Kafka`. If
it keeps falling, stop the instance. Its static IP address stays the same.
