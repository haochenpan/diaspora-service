# Deploy the service

A push to `main` deploys the service to production, unless it changes only
`docs/`, `mkdocs.yml` or Markdown files. To deploy `main` without a push:

```bash
gh workflow run deployment.yml --ref main
```

The [workflow](https://github.com/haochenpan/diaspora-service/blob/main/.github/workflows/deployment.yml)
tests the service, builds its image, and starts the image on AWS Lightsail, in
the container service `diaspora-web-service`. The old version answers until the
new one runs. If the new one does not start, the old one stays. Deploys run one
at a time.

## Check a deploy

1. Wait for the workflow:

    ```bash
    git fetch origin main
    gh run list --workflow deployment.yml --commit "$(git rev-parse origin/main)"
    gh run watch <run-id> --exit-status
    ```

    The list holds only runs of the last commit on `main`. Yours is the newest one,
    and it is not `completed`. If it is missing, GitHub has not started it yet. Then
    list the runs again.

2. Compare the version with the last commit on `main` that changed code:

    ```bash
    curl -sS https://diaspora-web-service.qpp943wkvr7b2.us-east-1.cs.amazonlightsail.com/openapi.json |
      jq -r .info.version
    ```

    It prints a number and the first 12 characters of the commit, such as
    `0.10.0+a0f5e60d1c2b`.

3. Write a record and read it, since a page that opens says nothing about AWS
   and Kafka. With the [SDK](https://github.com/globus-labs/diaspora-event-sdk):

    ```python
    from diaspora_event_sdk import Client

    client = Client()
    client.create_topic('deploy-check')
    client.produce('deploy-check', 'It works')
    print(client.read('deploy-check', 0)[0][0].value)
    client.delete_topic('deploy-check')
    ```

    It prints `It works`.

## When a deploy fails

Find the step that failed in the run on GitHub.

| Step | What to do |
| --- | --- |
| A step of the job `unit` | Fix the code or the test on `main`. |
| Configure AWS credentials | The workflow's own AWS key does not work. Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` again. |
| Check that KAFKA_ROLE_ARN is set | Set the [variable](#settings) that the message names. |
| Wait for the deployment to become active | [Read the log](4-operating.md#read-the-log) of the service. The last line names a missing setting, or the addresses of Kafka that did not answer. After 20 minutes the workflow stops waiting, and the deployment may still succeed. |
| Any other step | Read its message, and run the workflow again. |

## Go back

1. Start the previous version again. In the
   [Lightsail console](https://lightsail.aws.amazon.com/), open **Containers**,
   `diaspora-web-service` and **Deployments**. Under **Deployment versions**, open the
   menu of the version before the current one. Choose **Create new deployment** and
   then **Save and deploy**.

    That version comes back with its image and its settings. So a secret that you
    changed since then has its old value again. Older versions do not start, because
    the workflow deletes their images.

2. Undo the pull request on `main`, or the next push deploys the bad version again.
   This command opens a new pull request. Merge it.

    ```bash
    gh pr revert <number>
    ```

## Settings

Each deploy gives the service its settings from the secrets and variables of this
repository. A new value works from the next deploy.

| Setting | Where it comes from |
| --- | --- |
| `SERVER_CLIENT_ID`, `SERVER_SECRET` | The secrets `DOCKER_SERVER_CLIENT_ID` and `DOCKER_SERVER_SECRET` |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | The secrets `DOCKER_AWS_ACCESS_KEY_ID` and `DOCKER_AWS_SECRET_ACCESS_KEY` |
| `AWS_DEFAULT_REGION` | The secret `DOCKER_AWS_ACCOUNT_REGION` |
| `DEFAULT_SERVERS` | The secret `DOCKER_DEFAULT_SERVERS` |
| `KAFKA_ROLE_ARN` | The variable `KAFKA_ROLE_ARN` |

The [spec](https://claude.ai/artifact/14swARMreaRy35FJQxDexK) says what each one
is. The workflow signs in to AWS with a key of its own, the secrets
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, which the service never gets.
The live tests read `DOCKER_CLIENT_ID`, `DOCKER_CLIENT_SECRET` and
`DOCKER_CLIENT_SCOPE`.

To add a setting, change `web_service/main.py`, `deployment.yml` and
`.env.example`.

## Run only one container

Keep the scale of the container service at 1, and one process in the container.
The routes that change something take turns with a lock in memory. With two
processes, two users could get the same namespace name at the same time, or go
over their limits.
