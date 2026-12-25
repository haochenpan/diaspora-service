# Switch production to the rebuilt service

!!! warning "Nobody has run these steps yet"
    The AWS commands ran only against a simulated AWS. The outputs on this page
    are what they should print.

These steps replace the old service, with its `/api/v2` and `/api/v3` routes, by
the one on the branch `rebuild`. No data moves. Users keep their default
namespace and its topics, and need SDK 0.6.0.

The old and the new service use the same AWS user. That is why the new rights
come first, next to the old ones, and why the old ones go last.

Steps 1 to 5 can be undone, but not steps 1 and 2 while the new service runs in
production, since it needs them. In step 7, only the first point can be undone.

Delete this page after step 7.

## Before you start

You need the AWS CLI with an administrator's credentials, the GitHub CLI, `jq`
and Python 3.14, in bash or zsh.

1. In a checkout of the branch `rebuild`, [set up the service](1-running.md#set-up).
   Run every command from the root of that checkout.
2. Ask AWS for the ARN of the cluster:

    ```bash
    aws kafka list-clusters-v2 --region us-east-1 \
      --query 'ClusterInfoList[].ClusterArn' --output text
    ```

3. Fill it in here, once. All steps use these variables, so **in a new shell, run
   this block again**. `render` puts the parts of the ARN into the files of
   `deploy/iam/`.

    ```bash
    CLUSTER_ARN=<the ARN that AWS printed>
    IFS=:/ read -r _ _ _ REGION ACCOUNT_ID _ CLUSTER_NAME CLUSTER_UUID <<< "$CLUSTER_ARN"
    export AWS_PAGER='' AWS_DEFAULT_REGION=$REGION
    ROLE_ARN=arn:aws:iam::${ACCOUNT_ID}:role/diaspora-kafka-client
    KEY_ID=$(aws lightsail get-container-services --region us-east-1 \
      --service-name diaspora-web-service --output text \
      --query 'containerServices[0].currentDeployment.containers.flask.environment.AWS_ACCESS_KEY_ID')
    SERVICE_USER=$(aws iam get-access-key-last-used --access-key-id "$KEY_ID" \
      --query UserName --output text)
    render() {
      sed -e "s/<region>/$REGION/g" -e "s/<account-id>/$ACCOUNT_ID/g" \
        -e "s/<cluster-name>/$CLUSTER_NAME/g" -e "s/<cluster-uuid>/$CLUSTER_UUID/g" "$1"
    }
    render deploy/iam/kafka-role-policy.json | jq -r '.Statement[0].Resource[0]'
    aws iam get-user --user-name "$SERVICE_USER" --query User.Arn --output text
    render deploy/iam/kafka-role-trust-policy.json | jq -r '.Statement[0].Principal.AWS'
    ```

    It prints the ARN of the cluster, and then the AWS user of the service twice:
    the one that owns the key in production, and the one to which the new role will
    give access keys. If they differ, put the first one into
    `deploy/iam/kafka-role-trust-policy.json` on `rebuild`.

4. Install the new SDK in an environment of its own, with a program that writes
   and reads one record over HTTP and one with a Kafka client. The Kafka client
   matters, since nothing else uses the new role.

    ```bash
    python3.14 -m venv ~/octopus-check
    ~/octopus-check/bin/pip install \
      git+https://github.com/globus-labs/diaspora-event-sdk@rebuild
    cat > ~/octopus-check/check.py <<'EOF'
    from diaspora_event_sdk import Client, KafkaConsumer, KafkaProducer

    client = Client()
    topic = group = f'{client.namespace}.octopus-check'
    client.create_topic(topic)
    try:
        client.produce(topic, 'over HTTP')
        print('HTTP reads:', client.read(topic, 0)[0][0].value)
        with KafkaProducer() as producer:
            producer.send(topic, 'over Kafka').get(30)
        with KafkaConsumer(
            topic,
            group_id=group,
            auto_offset_reset='earliest',
            consumer_timeout_ms=30_000,
        ) as consumer:
            print('Kafka reads:', [next(consumer).value for _ in range(2)])
    finally:
        client.delete_topic(topic)
    EOF
    ```

5. Have the pull request of `rebuild` ready in both repositories, with green
   checks. Tell the users that programs with an older SDK stop at step 4.

## 1. Create the table and the role

1. Create the table:

    ```bash
    aws dynamodb create-table --table-name diaspora-names-table \
      --attribute-definitions AttributeName=name,AttributeType=S \
      --key-schema AttributeName=name,KeyType=HASH \
      --billing-mode PAY_PER_REQUEST \
      --query TableDescription.TableStatus --output text &&
      aws dynamodb wait table-exists --table-name diaspora-names-table
    ```

    It prints `CREATING`, and returns when the table is ready.

2. Create the role, and give it its rights:

    ```bash
    aws iam create-role --role-name diaspora-kafka-client \
      --assume-role-policy-document "$(render deploy/iam/kafka-role-trust-policy.json)" \
      --query Role.Arn --output text &&
      aws iam put-role-policy --role-name diaspora-kafka-client \
        --policy-name diaspora-kafka-client \
        --policy-document "$(render deploy/iam/kafka-role-policy.json)"
    ```

    It prints `arn:aws:iam::<account-id>:role/diaspora-kafka-client`.

**If a command fails:** `Invalid principal in policy` means that the user in the
trust policy does not exist. `ResourceInUseException` and `EntityAlreadyExists`
mean that the table or the role is there from an earlier try. Undo that one, and
create it again.

**Undo, only before step 4:**

```bash
aws dynamodb delete-table --table-name diaspora-names-table \
  --query TableDescription.TableStatus --output text
aws iam delete-role-policy --role-name diaspora-kafka-client \
  --policy-name diaspora-kafka-client &&
  aws iam delete-role --role-name diaspora-kafka-client
```

## 2. Give the service its new rights

```bash
aws iam put-user-policy --user-name "$SERVICE_USER" \
  --policy-name diaspora-web-service \
  --policy-document "$(render deploy/iam/service-policy.json)" &&
  aws iam list-user-policies --user-name "$SERVICE_USER" --output text &&
  aws iam list-attached-user-policies --user-name "$SERVICE_USER" --output text
```

The two lists show the new policy `diaspora-web-service` and the old one,
`diaspora-web-service-container`. Leave the old one. The running service needs it,
and so does [going back](#6-go-back-if-you-have-to).

**If a command fails:** Nothing has changed for the running service. Fix the cause
and run the command again.

**Undo, only before step 4:**

```bash
aws iam delete-user-policy --user-name "$SERVICE_USER" \
  --policy-name diaspora-web-service
```

## 3. Try the new service with production's settings

The new service asks Kafka only once, when it starts, whether it may use
`WriteDataIdempotently`. If AWS does not know the new rights by then, every write
fails until the next start. So first run the new service on your machine, with the
settings of the old one.

The live tests covered the same rights, but with roles, a table and a stand-in for
Globus of their own. This is the first time that the new service signs in as
production's AWS user, uses the role and the table of step 1, and asks the real
Globus.

```bash
(
  eval "$(aws lightsail get-container-services --region us-east-1 \
    --service-name diaspora-web-service --output json \
    --query 'containerServices[0].currentDeployment.containers.flask.environment' |
    jq -r 'to_entries[] | "export \(.key)=\(.value | @sh)"')"
  unset AWS_PROFILE AWS_SESSION_TOKEN
  export AWS_DEFAULT_REGION=$REGION KAFKA_ROLE_ARN=$ROLE_ARN
  uvicorn --factory web_service.main:create_production_app --port 8000
)
```

It prints `Uvicorn running on http://127.0.0.1:8000`. The parentheses keep the
secrets out of your shell. In another shell, run the check against it:

```bash
DIASPORA_SDK_URL=http://127.0.0.1:8000 \
  ~/octopus-check/bin/python ~/octopus-check/check.py
```

The first time, it prints a link to sign in with Globus. Then it prints:

```text
HTTP reads: over HTTP
Kafka reads: [b'"over HTTP"', b'"over Kafka"']
```

The check uses a topic on the real cluster, and deletes it. The old service goes
on as before.

**If it fails:** Stop the new service with Ctrl-C, wait a minute for the rights, and
start it again. If it still fails, the error in its log says what is wrong, as in
[Find the cause of a 502](4-operating.md#find-the-cause-of-a-502). If only the
Kafka client fails, look at the rights of the role from step 1.

**Undo:** There is nothing to undo. Stop the new service with Ctrl-C.

## 4. Deploy the new service

1. Set the variable. Without it, the workflow stops before it deploys.

    ```bash
    gh variable set KAFKA_ROLE_ARN --body "$ROLE_ARN" && gh variable get KAFKA_ROLE_ARN
    ```

    It prints `arn:aws:iam::<account-id>:role/diaspora-kafka-client`, with the number
    of the account.

2. Merge as one commit, so that one revert undoes it. The merge deploys.

    ```bash
    gh pr merge rebuild --squash && git fetch origin main
    gh run list --workflow deployment.yml --commit "$(git rev-parse origin/main)"
    gh run watch <run-id> --exit-status
    ```

    The list holds only runs of the merged commit. If it is empty, GitHub has not
    started the run yet. Then list the runs again. The last command ends with
    `completed with 'success'`. Until then, the old service answers.

3. Check the version, and then the way of a record:

    ```bash
    curl -sS https://diaspora-web-service.qpp943wkvr7b2.us-east-1.cs.amazonlightsail.com/openapi.json |
      jq -r .info.version
    ~/octopus-check/bin/python ~/octopus-check/check.py
    ```

    The version is `0.10.0+` and the first 12 characters of the new commit on
    `main`. The check prints the same two lines as in step 3. The page at `/` is
    not enough, because it opens without AWS and Kafka.

**If the workflow fails:** The old service still runs. [Find the step that
failed](3-deploying.md#when-a-deploy-fails).

**If the check fails:** [Read the log](4-operating.md#read-the-log). After
`ClusterAuthorizationFailedError`, the new service only has to start again. In the
Lightsail console, open the menu of the newest version, as in
[step 6](#6-go-back-if-you-have-to), and choose **Create new deployment**. Do not run
the workflow again for this, because it then deletes the image of the old service. If
you cannot find the cause in a few minutes, go back.

**Undo:** [Go back](#6-go-back-if-you-have-to).

## 5. Release the SDK

Do this on the same day. Until then, no released SDK works with production. Run
these commands in a checkout of the
[SDK](https://github.com/globus-labs/diaspora-event-sdk).

1. The SDK's tests run against the branch `rebuild` of the service, which gets no
   changes any more. Point them to `main` before you merge:

    ```bash
    git switch rebuild && git pull
    sed -i.bak -e '/ref: rebuild/d' -e 's/\[main, rebuild\]/[main]/' .github/workflows/tests.yml
    rm .github/workflows/tests.yml.bak
    git diff
    ```

    The diff shows two changes: the line `ref: rebuild` is gone, and `branches` holds
    only `main`. Commit them, and wait for the checks:

    ```bash
    git commit --all --message 'Test against the main branch of the service' && git push
    gh pr checks rebuild --watch
    ```

2. Merge and set the tag, which publishes the SDK:

    ```bash
    gh pr merge rebuild --merge && git fetch origin main &&
      git tag v0.6.0 origin/main && git push origin v0.6.0
    gh run list --workflow release.yml --commit "$(git rev-parse v0.6.0)"
    gh run watch <run-id> --exit-status
    ```

    If the list is empty, repeat it until the run is there.

3. Check the release:

    ```bash
    ~/octopus-check/bin/pip index versions diaspora-event-sdk
    ```

    The first line is `diaspora-event-sdk (0.6.0)`.

**If the workflow fails:** Nothing was published. Delete the tag with
`git push --delete origin v0.6.0` and `git tag --delete v0.6.0`, fix the cause, and
set the tag again.

**Undo:** PyPI never takes the same version twice, so do not delete the release.
[Yank it](https://docs.pypi.org/project-management/yanking/), and `pip` installs
0.5.1 again.

## 6. Go back, if you have to

1. Start the old service again. In the
   [Lightsail console](https://lightsail.aws.amazon.com/), open **Containers**,
   `diaspora-web-service` and **Deployments**. Under **Deployment versions**, open the
   menu of the newest version from before the merge. Choose **Create new deployment**
   and then **Save and deploy**.

    That version comes back with its own image and settings. Do not choose **Modify
    your deployment** with the old image, because the old service does not start with
    the new settings.

    This works until the workflow has succeeded twice since the merge. Then it has
    deleted the old image, and only the next point brings the old service back.

2. Revert the merge on `main`, or the next push brings the new service back:

    ```bash
    gh pr revert <number of the pull request of rebuild>
    gh pr checks <number of the new pull request> --watch
    gh pr merge <number of the new pull request> --squash && git fetch origin main
    gh run list --workflow deployment.yml --commit "$(git rev-parse origin/main)"
    gh run watch <run-id> --exit-status
    ```

    This builds the old service with its own workflow, which needs the old secrets,
    the old variable and the old policy. All of them are there until step 7.

3. Yank SDK 0.6.0, as in step 5, and tell the users to install 0.5.1.

After points 1 and 2, the [version](#4-deploy-the-new-service) starts with `0.9.1+`.

The old service does not learn what happened in between. It does not know new
namespaces, topics and permissions, and it still lists topics that are gone. The
records in all other topics are there. The table, the role and the new rights can
stay for the next try.

**If the revert has conflicts:** Another change came after the merge. Revert that one
first.

## 7. Delete what the old service used

Do this when nobody will go back. It also ends the last of the old access keys, so
a program that still connects to Kafka with one stops. In a new shell, first run the
block with the variables from [Before you start](#before-you-start) again.

1. Detach the old policy, wait a minute, and run the check again. It shows that the
   new rights are enough.

    ```bash
    OLD_POLICY=arn:aws:iam::${ACCOUNT_ID}:policy/diaspora-service/diaspora-web-service-container
    aws iam detach-user-policy --user-name "$SERVICE_USER" --policy-arn "$OLD_POLICY" &&
      aws iam list-attached-user-policies --user-name "$SERVICE_USER" --output text &&
      sleep 60 && ~/octopus-check/bin/python ~/octopus-check/check.py
    ```

    It prints only the two lines of the check. If AWS answers with an error, or lists
    the old policy, the check does not count.

    **If the check fails:** Attach it again, with `aws iam attach-user-policy` and
    the same two options. It is the last thing that you can undo.

2. List what goes:

    ```bash
    aws iam list-users --path-prefix /msk-users/ --query 'Users[].[UserName]' --output text
    for folder in /msk-policy/ /diaspora-service/ /diaspora-test/; do
      aws iam list-policies --scope Local --path-prefix $folder \
        --query 'Policies[].[Arn]' --output text
    done
    aws dynamodb list-tables --query 'TableNames[]' --output text
    ```

    The name of each user is a Globus ID, or starts with `test-subject-`. If there
    is another name, find out who uses it before you go on. The tables are
    `diaspora-names-table`, which stays, the three old ones, and some that start with
    `test-`.

3. Delete the AWS users of the old service and of its live tests, with their keys:

    ```bash
    for user in $(aws iam list-users --path-prefix /msk-users/ \
        --query 'Users[].UserName' --output text) diaspora-live-tests; do
      for key in $(aws iam list-access-keys --user-name "$user" \
          --query 'AccessKeyMetadata[].AccessKeyId' --output text); do
        aws iam delete-access-key --user-name "$user" --access-key-id "$key"
      done
      for policy in $(aws iam list-attached-user-policies --user-name "$user" \
          --query 'AttachedPolicies[].PolicyArn' --output text); do
        aws iam detach-user-policy --user-name "$user" --policy-arn "$policy"
      done
      aws iam delete-user --user-name "$user" && echo "Deleted $user"
    done
    ```

    It prints `Deleted` and the name for each user.

4. Delete their policies. AWS deletes a policy only without its older versions.

    ```bash
    for folder in /msk-policy/ /diaspora-service/ /diaspora-test/; do
      for policy in $(aws iam list-policies --scope Local --path-prefix $folder \
          --query 'Policies[].Arn' --output text); do
        for version in $(aws iam list-policy-versions --policy-arn "$policy" \
            --query 'Versions[?!IsDefaultVersion].VersionId' --output text); do
          aws iam delete-policy-version --policy-arn "$policy" --version-id "$version"
        done
        aws iam delete-policy --policy-arn "$policy" && echo "Deleted $policy"
      done
    done
    ```

    It prints `Deleted` and the ARN for each policy.

5. Delete the tables:

    ```bash
    for table in diaspora-keys-table diaspora-users-table diaspora-namespace-table \
        $(aws dynamodb list-tables --output text \
          --query 'TableNames[?starts_with(@, `test-`)]'); do
      aws dynamodb delete-table --table-name "$table" \
        --query 'TableDescription.[TableName,TableStatus]' --output text
    done
    ```

    It prints each name with `DELETING`.

6. Delete the secrets and the variable that no workflow reads any more:

    ```bash
    for secret in DOCKER_AWS_ACCOUNT_ID DOCKER_MSK_CLUSTER_NAME \
        DOCKER_MSK_CLUSTER_ARN_SUFFIX LIVE_TESTS_AWS_ACCESS_KEY_ID \
        LIVE_TESTS_AWS_SECRET_ACCESS_KEY; do
      gh secret delete "$secret"
    done
    gh variable delete DOCKER_IAM_USER_PERMISSIONS_BOUNDARY_NAME
    ```

    It prints `Deleted` for each. `HTTP 404` means that it was not set.

7. Repeat the commands of the second point. They print no users and no policies, and
   only the table `diaspora-names-table`.

**If a command fails:** Run it again. Each loop finds what is left. `NoSuchEntity`
and `ResourceNotFoundException` mean that it is gone already. `DeleteConflict` means
that something still uses the user or the policy.
