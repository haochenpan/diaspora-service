# Runbook

These are the commands for whoever looks after Octopus in production. The
chapter [CI/CD](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#8a3db746-6f24)
of the Octopus Documentation explains what runs where, how a deployment works,
and how to go back.

You need bash or zsh, `jq`, the GitHub CLI in a checkout of this repository, and
the AWS CLI with an administrator's credentials. The commands that change
something were tried only on stand-ins.

## Deploy and check

1. Deploy `main`, and wait. After a merge that changes code, leave out the first
   command:

    ```bash
    gh workflow run deployment.yml --ref main
    gh run watch --exit-status $(gh run list --workflow deployment.yml \
      --limit 1 --json databaseId --jq '.[].databaseId')
    ```

    It fails if the deployment fails. If it says at once that the run has already
    completed, that can be the run before yours. Then look at the version in step 2,
    and run the second command again if it is the old one.

2. Show the version:

    ```bash
    curl -sS https://diaspora-web-service.qpp943wkvr7b2.us-east-1.cs.amazonlightsail.com/openapi.json |
      jq -r .info.version
    ```

    It ends with the first 12 characters of the commit, as in
    `0.10.0+a0f5e60d1c2b`.

3. Write and read, in Python with the
   [SDK](https://github.com/globus-labs/diaspora-event-sdk):

    ```python
    from diaspora_event_sdk import Client, KafkaProducer

    client = Client()
    topic = f'{client.namespace}.deploy-check'
    client.create_topic(topic)
    try:
        client.produce(topic, 'over HTTP')
        with KafkaProducer() as producer:
            producer.send(topic, 'over Kafka').get(30)
        print([record.value for record in client.read(topic, 0)[0]])
    finally:
        client.delete_topic(topic)
    ```

    It prints `['over HTTP', 'over Kafka']`.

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

If a deployment does not become active, the last lines of the log say why:

- `Unable to bootstrap from` means that Kafka is down, or that it refused the
  AWS key or the rights of the service.
- `KeyError` names a setting that `deployment.yml` does not pass on.

## Find the cause of a 502

A user who gets 502 sees only `Globus failed`, `AWS failed` or `Kafka failed`.
The log has the same words, and below them the error:

```bash
service_log 2026-12-26T07:00:00Z | grep -E '(Globus|AWS|Kafka) failed$|(Error|Exception): '
```

| Words | The error has | What to do |
| --- | --- | --- |
| `Globus failed` | `401` | Globus refuses `SERVER_SECRET`. [Replace it](#replace-the-globus-secret). |
| `AWS failed` | `AccessDenied` | The service lacks a right, or the role does not trust its AWS user. [Give the rights](#change-the-rights-in-aws) again. |
| `AWS failed` | `UnrecognizedClientException` or `InvalidClientTokenId` | The AWS key of the service is inactive or deleted. [Replace it](#replace-the-aws-key). |
| `AWS failed` | `ParamValidationError` | The repository variable `KAFKA_ROLE_ARN` is empty or wrong. Set it to the ARN of the role `diaspora-kafka-client`, and [deploy](#deploy-and-check). |
| `Globus failed` or `AWS failed` | Anything else | Globus or AWS is down, or cannot be reached. Wait. |
| `Kafka failed` | `TopicAuthorizationFailedError` or `GroupAuthorizationFailedError` | The service lacks a right on topics or groups. Give the rights again. |
| `Kafka failed` | Anything else, such as `KafkaTimeoutError`, `InvalidReplicationFactorError` or `Kafka did not finish within 30 seconds` | A broker is down or slow. [Look for an update](#when-amazon-updates-a-broker). |

A 500 is a mistake in the code of the service. The log has it after
`Exception in ASGI application`.

## When Amazon updates a broker

Amazon
[updates the two brokers](https://docs.aws.amazon.com/msk/latest/developerguide/patching-impact.html)
about once a month, one at a time, in about two hours. Some requests get 502
meanwhile. It ends by itself. An update has the type `SECURITY_PATCHING` among
the last three operations:

```bash
CLUSTER_ARN=$(aws kafka list-clusters-v2 --region us-east-1 --output text \
  --query "ClusterInfoList[?ClusterName=='diaspora'].ClusterArn")
aws kafka list-cluster-operations-v2 --region us-east-1 --output table \
  --cluster-arn "$CLUSTER_ARN" \
  --query 'sort_by(ClusterOperationInfoList,&StartTime)[-3:].[OperationType,OperationState,StartTime,EndTime]'
```

If only creating and deleting topics stalls, and both brokers run, look at their
[CPU credits](#look-after-the-kafka-console).

## When a disk of Kafka fills up

AWS sends an email when a disk is more than 60% full. When it is full, nobody can
write. One user can write 5 MB/s to each broker, and both disks keep every record.
So the rest can be full after two hours.

1. Look for the largest topics in the [console](#look-after-the-kafka-console).
2. Ask the owner to stop the program, and to delete the topic or shorten its
   `retention_ms`. The namespace `ns-456789abcdef` belongs to the user whose
   Globus ID ends with `456789abcdef`. The DynamoDB table `diaspora-names-table`
   names the owner of any other namespace.

## Replace the AWS key

An AWS user can have two keys, so the old one works until the service has the new
one.

1. Show the key that the service uses, and then all keys of its user. The first
   key must also be in the list. If the list has another one, delete that one, as
   in step 5.

    ```bash
    aws lightsail get-container-services --region us-east-1 \
      --service-name diaspora-web-service --output text \
      --query 'containerServices[0].currentDeployment.containers.flask.environment.AWS_ACCESS_KEY_ID'
    aws iam list-access-keys --user-name diaspora-web-service-container \
      --query 'AccessKeyMetadata[].[AccessKeyId,Status,CreateDate]' --output text
    ```

2. Create a key and store it. Nothing prints it.

    ```bash
    aws iam create-access-key --user-name diaspora-web-service-container --output json |
      jq -r '.AccessKey | "DOCKER_AWS_ACCESS_KEY_ID=\(.AccessKeyId)",
        "DOCKER_AWS_SECRET_ACCESS_KEY=\(.SecretAccessKey)"' |
      gh secret set --env-file -
    ```

    If it prints an error, list the keys again, delete the new one if there is
    one, and repeat this step before anybody deploys.

3. [Deploy and check](#deploy-and-check).
4. If the check passed, turn the old key off, and check again. `--status Active`
   turns it back on.

    ```bash
    aws iam update-access-key --user-name diaspora-web-service-container \
      --access-key-id <old-key-id> --status Inactive
    ```

5. A few days later, delete it. You then cannot go back to a version that was
   deployed with the old key.

    ```bash
    aws iam delete-access-key --user-name diaspora-web-service-container \
      --access-key-id <old-key-id>
    ```

## Replace the Globus secret

1. In the [developer settings of Globus](https://app.globus.org/settings/developers),
   open the client whose ID is `SERVER_CLIENT_ID`, and add a client secret. Keep
   the client itself, since the token of every user is for its ID.
2. Store the secret. Do this in a terminal, where the command asks for it. An
   agent or a script without input would store an empty one.

    ```bash
    gh secret set DOCKER_SERVER_SECRET
    ```

3. [Deploy and check](#deploy-and-check).
4. If the check passed, delete the old secret in Globus. You then cannot go back to
   a version that was deployed with it.

## Change the rights in AWS

`deploy/iam/` holds three policies: the rights of the service's AWS user, the
rights of the role that all access keys come from, and who may use that role. If
new code needs a new right, give it to AWS from the branch of that code, before
you merge. If you take a right away, do it after the deployment.

Run this from the root of the repository:

```bash
CLUSTER_ARN=$(aws kafka list-clusters-v2 --region us-east-1 --output text \
  --query "ClusterInfoList[?ClusterName=='diaspora'].ClusterArn")
IFS=:/ read -r _ _ _ REGION ACCOUNT_ID _ CLUSTER_NAME CLUSTER_UUID <<< "$CLUSTER_ARN"
render() {
  sed -e "s/<region>/$REGION/g" -e "s/<account-id>/$ACCOUNT_ID/g" \
    -e "s/<cluster-name>/$CLUSTER_NAME/g" \
    -e "s/<cluster-uuid>/${CLUSTER_UUID:?The cluster was not found}/g" "$1"
}

aws iam put-user-policy --user-name diaspora-web-service-container \
  --policy-name diaspora-web-service \
  --policy-document "$(render deploy/iam/service-policy.json)"
aws iam put-role-policy --role-name diaspora-kafka-client \
  --policy-name diaspora-kafka-client \
  --policy-document "$(render deploy/iam/kafka-role-policy.json)"
aws iam update-assume-role-policy --role-name diaspora-kafka-client \
  --policy-document "$(render deploy/iam/kafka-role-trust-policy.json)"
```

If it works, it prints nothing. Kafka accepts new rights after about five
minutes. To undo it, run it again with the files of the commit before.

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
this repository, as `deployment.yml` says. A new value works from the next
deployment. The secrets `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are the
key of the workflow. The key of the service is in `DOCKER_AWS_ACCESS_KEY_ID` and
`DOCKER_AWS_SECRET_ACCESS_KEY`.

To add a setting, change `web_service/main.py` and `deployment.yml`.

## Look after the Kafka console

The console is Kafbat UI on the Lightsail instance `kafbat-ui`. To upgrade it:

1. Connect to the instance from the Lightsail console.
2. Put the tag of the [new release](https://github.com/kafbat/kafka-ui/releases)
   into the `image:` line, and restart:

    ```bash
    cd /srv/docker &&
      sudo cp -p docker-compose.yml docker-compose.yml.bak &&
      sudoedit docker-compose.yml &&
      sudo docker-compose pull &&
      sudo docker-compose up -d
    ```

3. Wait two minutes, and check that `sudo docker ps` shows the new tag and that
   the login page opens. To go back, copy `docker-compose.yml.bak` over
   `docker-compose.yml`, and run the last command again.
4. Change the tag in `kafka-console.sh` too.

After any change to the console, watch the metric `CPUCreditBalance` of both
brokers in CloudWatch, in the namespace `AWS/Kafka`. Its maximum is 576. Each
refresh reads every topic and group, and one every 30 seconds once used the
credits up. If the metric keeps falling, stop the instance. Its static IP address
stays the same.

`kafka-console.sh` is the launch script for a new instance, with Ubuntu 24.04 and
1 GB of memory. Fill in the login and the AWS key first, since both are masked.
The running instance has the user `bitnami`, and a new one has `ubuntu`. Attach
the static IP address `kafbat-ui-static-ip` to a new one.
