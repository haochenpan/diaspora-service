# Octopus web service

[![Tests](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/tests.yml)
[![Deployment](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml/badge.svg)](https://github.com/haochenpan/diaspora-service/actions/workflows/deployment.yml)

Octopus is the event fabric of the
[Diaspora project](https://diaspora-project.github.io/). It carries events,
called records here, between scientific programs, such as the readings of an
instrument or the state of a job. One program writes them to a topic in the
cloud, which keeps them for at least 7 days. Others read them from anywhere.

This repository holds the web service of Octopus. It stands in front of an
Apache Kafka cluster on AWS, and offers:

- **Sign-in with Globus.** You need no other account.
- **Topics.** Create them in namespaces of your own, add partitions, and delete
  them.
- **Permissions.** Share a topic, or a namespace with all its topics, with
  another user, to read or to write.
- **Records over HTTPS.** Write and read them where a firewall blocks Kafka.
- **Access keys**, valid for 15 minutes. With one, a Kafka client that supports
  Amazon's sign-in for MSK connects to the cluster directly.

To use Octopus from Python, install the
[Diaspora Event SDK](https://github.com/globus-labs/diaspora-event-sdk).

## Learn more

- Look up the
  [HTTP API](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#d0bdaac2-80ba)
  with its limits and errors, how the
  [service works inside](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#6b8bfdae-b623),
  and how it is
  [tested and deployed](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#8a3db746-6f24)
  in the
  [Octopus Documentation](https://claude.ai/artifact/14swARMreaRy35FJQxDexK#c32797d1-3e01).
- To run the service on your machine or change it, read
  [CONTRIBUTING.md](CONTRIBUTING.md).
- To look after it in production, read the [runbook](deploy/README.md).
