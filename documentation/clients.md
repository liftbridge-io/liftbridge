---
id: clients
title: Clients
---

Currently, there are limited client libraries available for Liftbridge.
However, Liftbridge uses gRPC for its client API, so low-level client libraries
can be generated quite easily using the [Liftbridge protobuf
definitions](https://github.com/liftbridge-io/liftbridge/blob/master/api/api.proto). See the [client
implementation guidance](client_implementation.md) documentation for help on
implementing a Liftbridge client library.

Available client libraries are listed below. Libraries with an asterisk are
official clients.

## Go

[`github.com/liftbridge-io/liftbridge/client/v3`](https://github.com/liftbridge-io/liftbridge/tree/master/client)*, in the
Liftbridge repository. Its earlier versions (v2 and before) are
[go-liftbridge](https://github.com/liftbridge-io/go-liftbridge).

## Java
[java-liftbridge](https://github.com/liftbridge-io/java-liftbridge)* (API v2, not
maintained since 2020)

## Rust

[liftbridge-rs](https://github.com/liftbridge-io/liftbridge-rs)* (API v2, not
maintained since 2020)

## Node.js

[node-liftbridge](https://github.com/paambaati/node-liftbridge)

## Python

[python-liftbridge](https://github.com/dgzlopes/python-liftbridge)
