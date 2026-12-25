# Contributing

A merge to `main` that changes code deploys the service to production. So
every change goes through a pull request, and `main` accepts it only when the
check `unit / pytest` passes.

## Make a change

1. [Set up your machine](docs/1-running.md#set-up), and install the Git hooks:

    ```bash
    pre-commit install
    ```

2. Change the code, and [test it](docs/2-testing.md). The spec has the
   [coding rules](https://claude.ai/artifact/14swARMreaRy35FJQxDexK), in its
   chapter "Rules for agents". Three things need Haochen's agreement:
   `web_service/core.py`, `web_service/bodies.py` and the tests in
   `tests/contract/`.
3. If users can see the change, raise `version` in `pyproject.toml`. The page of
   the service shows it.
4. Open a pull request. Write its title as a command, such as "Read a row with
   strong consistency". It becomes the message of the one commit on `main`.

If detect-secrets flags a value that is not a secret, end the line with
`# pragma: allowlist secret`.

## Change the docs

The pages are in `docs/`, and the front page is `README.md`. Preview the site at
<http://127.0.0.1:8001/>:

```bash
pip install -e '.[docs]'
mkdocs serve --dev-addr 127.0.0.1:8001
```

Pull requests run `mkdocs build --strict`, which fails on a broken link. A merge
to `main` publishes the site.

## Change a dependency

`pyproject.toml` names the dependencies. `requirements.txt` locks their versions
for the image, and `requirements-dev.txt` for the tools of developers. After a
change in `pyproject.toml`, run the command in the second line of each file,
`requirements.txt` first, with today's date for `--exclude-newer`. Add
`--upgrade` to move every package to its newest version.

Dependabot proposes updates once a month.
