# Octopus web service

[![Tests](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml)
[![Deployment](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml)

Octopus carries records, such as the readings of an instrument or the state of a
job, between scientific programs. One program writes them to a topic in the
cloud, and others read them from anywhere, at once or days later. Octopus is
part of the [Diaspora project](https://diaspora-project.github.io/).

This repository holds the web service of Octopus. It stands in front of an
Apache Kafka cluster on AWS, and offers:

- **Sign-in with Globus.** Users need no other account.
- **Topics**, which users create, grow and delete by themselves.
- **Permissions.** Share a topic, or a namespace with all its topics, with
  another user, to read or to write.
- **Records over HTTPS.** Write and read them where no Kafka client can run.
- **Access keys** that let any Kafka client connect to the cluster directly.

To use Octopus from Python, install the
[Diaspora Event SDK](https://github.com/globus-labs/diaspora-event-sdk).

## Learn more

- The Octopus Documentation describes the
  [HTTP API](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#d0bdaac2-80ba),
  the [SDK](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#1d8e2ea6-d83b),
  how the
  [service](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#6b8bfdae-b623)
  works inside, and how it is
  [tested and deployed](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#8a3db746-6f24).
- [CONTRIBUTING.md](CONTRIBUTING.md) says how to run the service on your machine
  and change it.
- The [runbook](deploy/README.md) has the commands for production.
