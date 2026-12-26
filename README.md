# Octopus web service

[![Tests](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml)
[![Deployment](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml)

Octopus is the event fabric of the
[Diaspora project](https://diaspora-project.github.io/). It carries records of
events, such as the reading of an instrument or the state of a job, between
scientific programs. One program writes them to a topic in the cloud, and others
read them from anywhere. A topic keeps each record for at least 7 days.

This repository holds the web service of Octopus. It stands in front of an
Apache Kafka cluster on Amazon MSK, and offers:

- **Sign-in with Globus.** You need no other account.
- **Topics.** Create them in namespaces of your own, add partitions, and delete
  them.
- **Permissions.** Share a topic, or a namespace with all its topics, with
  another user, to read or to write.
- **Records over HTTPS.** Write and read them where a firewall blocks Kafka.
- **Access keys.** Connect a Kafka client to the cluster directly, if it supports
  the sign-in of Amazon MSK. A key is valid for 15 minutes.

To use Octopus from Python, install the
[Diaspora Event SDK](https://github.com/globus-labs/diaspora-event-sdk).

## Learn more

- The
  [Octopus Documentation](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#c32797d1-3e01)
  describes the
  [HTTP API](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#d0bdaac2-80ba)
  with its limits and errors, how the
  [service works inside](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#6b8bfdae-b623),
  and how it is
  [tested and deployed](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#8a3db746-6f24).
- To run the service on your machine or change it, read
  [CONTRIBUTING.md](CONTRIBUTING.md).
- To look after it in production, read the [runbook](deploy/README.md).
