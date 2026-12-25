# Look after the service

The AWS commands on this page need an administrator's credentials.

## Read the log

The log holds the start of the service and its errors, but no requests. Lightsail
keeps it for three days. This function prints everything since a time in UTC, for
example with `service_log 2026-12-26T07:00:00Z`:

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

A user who gets 502 sees only `Globus failed`, `AWS failed` or `Kafka failed`. The
log has the same words, and below them the error:

```bash
service_log 2026-12-26T07:00:00Z | grep -E '(Globus|AWS|Kafka) failed$|Error: '
```

| Words | The error has | Cause | What to do |
| --- | --- | --- | --- |
| `Globus failed` | `401` | Globus refuses `SERVER_SECRET`. | [Replace the secret](#replace-the-globus-secret). |
| `Globus failed` | Anything else | Globus is down, or cannot be reached. | Look at the [status of Globus](https://status.globus.org/), and wait. |
| `AWS failed` | `AccessDenied` | The service lacks a right, or the role does not trust its AWS user. | [Give it the rights](#change-the-rights-in-aws) again. |
| `AWS failed` | `ResourceNotFoundException` | The table `diaspora-names-table` is missing in the region of the service. | Check `AWS_DEFAULT_REGION`. |
| `AWS failed` | `UnrecognizedClientException` or `InvalidClientTokenId` | The AWS key of the service is inactive or deleted. | [Replace the key](#replace-the-aws-key). |
| `AWS failed` | `ValidationError` in `AssumeRole` | The policy of an access key is over 2,048 characters. | Lower [the limit](#change-a-limit) that you raised. |
| `Kafka failed` | `KafkaTimeoutError`, `KafkaConnectionError`, `InvalidReplicationFactorError`, `CoordinatorNotAvailableError` or `OffsetNotAvailableError` | A broker is down. | [Wait for it](#while-amazon-restarts-a-broker). |
| `Kafka failed` | `ClusterAuthorizationFailedError` | The service lacked `WriteDataIdempotently` when it started. It asks only once, and refuses every write from then on. | Give it the rights, wait a minute, and [deploy](3-deploying.md) again. |
| `Kafka failed` | `TopicAuthorizationFailedError` or `GroupAuthorizationFailedError` | The service lacks a right on topics or groups. | Give it the rights again. |

Two other errors look different:

- **`Kafka did not finish within 30 seconds`** also answers 502, but is not in
  the log. Kafka took too long to create or delete a topic. The same request
  finishes the work.
- **500** is a mistake in the service. The log has it after `Exception in ASGI
  application`.

## While Amazon restarts a broker

Amazon
[updates the brokers](https://docs.aws.amazon.com/msk/latest/developerguide/patching-impact.html)
one at a time. The cluster has two, and both must store a record. So while one is
down:

| Request | Answer |
| --- | --- |
| Write records | 502 after 30 seconds |
| Create a topic, add partitions, commit offsets | 502 |
| Delete a topic | 502, but the topic is gone. A second request gets 404. |
| Show what a topic holds, or share it | 502 at first, and for some topics until the broker is back |
| Everything else, such as reading records and `POST /key` | Works |

This ends without your help a few seconds after the broker is back. Look for the
type `SECURITY_PATCHING` in the list of operations:

```bash
aws kafka list-clusters-v2 --region us-east-1 \
  --query 'ClusterInfoList[].ClusterArn' --output text
aws kafka list-cluster-operations-v2 --region us-east-1 --cluster-arn <arn> \
  --query 'ClusterOperationInfoList[].[OperationType,OperationState,StartTime,EndTime]' \
  --output table
```

If creating and deleting topics stalls although both brokers run, look at their
[CPU credits](kafka-console/intro.md#broker-cpu-credits).

## Replace the AWS key

An AWS user can have two keys, so the old one works until the service has the new
one.

1. List the keys. If there are two, delete the one that the service does not use.

    ```bash
    SERVICE_USER=diaspora-web-service-container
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

3. [Deploy and check](3-deploying.md).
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
   open the client with the ID `SERVER_CLIENT_ID`, and add a client secret. Keep
   the client itself, since every user's token is for its ID.
2. Store the secret. The command asks for it.

    ```bash
    gh secret set DOCKER_SERVER_SECRET
    ```

3. [Deploy and check](3-deploying.md).
4. Delete the old secret in Globus.

## Change the rights in AWS

`deploy/iam/` holds three policies: the rights of the service's AWS user, the
rights of the role that all access keys come from, and who may use that role. After
a change there, give them to AWS from the root of the repository:

```bash
CLUSTER_ARN=<the ARN of the cluster, from aws kafka list-clusters-v2>
IFS=:/ read -r _ _ _ REGION ACCOUNT_ID _ CLUSTER_NAME CLUSTER_UUID <<< "$CLUSTER_ARN"
render() {
  sed -e "s/<region>/$REGION/g" -e "s/<account-id>/$ACCOUNT_ID/g" \
    -e "s/<cluster-name>/$CLUSTER_NAME/g" -e "s/<cluster-uuid>/$CLUSTER_UUID/g" "$1"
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

The commands print nothing. To undo them, run them again with the files of the
commit before.

## Change a limit

The [limits](https://claude.ai/artifact/14swARMreaRy35FJQxDexK) are constants in
`web_service/core.py`. Change the constant, the contract test that counts up to
it, and the table in the spec. Some have a limit of their own:

| Constant | How far it can go |
| --- | --- |
| `MAX_NAMESPACES`, `MAX_SHARED` | One of them can grow by one. AWS allows the policy of an access key 2,048 characters, and the longest has 1,948. |
| `MAX_PARTITIONS` | Amazon [recommends](https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html) at most 300 partitions on a broker of the type `kafka.t3.small`. Both copies of a partition count. |
| `MAX_RECORD_BYTES` | 1,048,576 with everything that Kafka adds. For more, also give the producer in `topics.py` a larger `max_request_size`. The cluster takes 8 MiB. |
| `KEY_SECONDS` | 900 is the least that AWS allows, and 3,600 the most that the role allows. |

No test measures the policy, so after a change of `MAX_NAMESPACES` or
`MAX_SHARED`, print the length of the longest one:

```bash
python - <<'EOF'
from web_service import core, namespaces

names = [f'{i:032}' for i in range(core.MAX_NAMESPACES + core.MAX_SHARED)]
owned, shared = names[1 : core.MAX_NAMESPACES], names[core.MAX_NAMESPACES :]
given = dict.fromkeys(['ns-456789abcdef', *owned], core.Access.OWNER)
given |= {f'{name}.{name}': core.Access.WRITE for name in shared}
given[f'{shared[0]}.{shared[0]}'] = core.Access.READ
print(len(namespaces.policy(given)))
EOF
```
