# Diaspora Event Fabric Service

[![Docs Status](https://github.com/haochenpan/diaspora-service/actions/workflows/docs.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/docs.yml)
[![Tests Status](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml)
[![Deployment Status](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml)
[![Pre-Commit CI Status](https://results.pre-commit.ci/badge/github/haochenpan/diaspora-service/main.svg)](https://results.pre-commit.ci/latest/github/haochenpan/diaspora-service/main)
[![MIT License](https://img.shields.io/badge/license-MIT-blue)](https://opensource.org/licenses/MIT)

This repository holds the web service of Octopus, the event fabric of the
[Diaspora project](https://diaspora-project.github.io/). Programs use it to
create Kafka topics in the cloud, to share them with other users, and to write
and read records over HTTP. Users sign in with Globus.

The service is one FastAPI process on AWS Lightsail. The topics are on a Kafka
cluster on Amazon MSK.

## How it behaves

- The [Octopus spec](https://claude.ai/artifact/14swARMreaRy35FJQxDexK)
  describes the HTTP API, the SDK, and how the service works inside. Start
  there if you are new to Octopus.
- The [page of the service](https://diaspora-web-service.qpp943wkvr7b2.us-east-1.cs.amazonlightsail.com/)
  lists every route, and lets you try it.
- The [Diaspora Event SDK](https://github.com/globus-labs/diaspora-event-sdk)
  calls the service from Python.

## How to work on it

- [Run it on your machine](https://haochenpan.github.io/diaspora-service/latest/1-running/)
- [Test it](https://haochenpan.github.io/diaspora-service/latest/2-testing/)
- [Deploy it](https://haochenpan.github.io/diaspora-service/latest/3-deploying/)
- [Look after it](https://haochenpan.github.io/diaspora-service/latest/4-operating/)
- [Change it](https://github.com/haochenpan/diaspora-service/blob/main/CONTRIBUTING.md)

Ask questions and report bugs in the
[issue tracker](https://github.com/haochenpan/diaspora-service/issues). Report
a vulnerability privately, as the
[security policy](https://github.com/haochenpan/diaspora-service/blob/main/.github/SECURITY.md)
says.
