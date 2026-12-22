# Changelog

This file contains all the notable changes done to the Ballerina `solace.jms` package through the releases.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `jms:MessageProducer` client to send messages to a Solace queue or topic
- `jms:MessageConsumer` client to receive messages from a Solace queue or topic
- `jms:Listener` to receive messages from a Solace queue or topic via a Ballerina service
- `jms:Caller` to acknowledge messages and manage transactions within a service
- Support for basic, Kerberos, and OAuth2 authentication, and TLS secured connections
- Support for setting a per-message time-to-live via `Message.timeToLive`
- Support for configuring guaranteed-delivery flow control via `transportWindowSize`, `ackThreshold`, and `ackTimer`
- Distributed tracing: a `jms:Listener` handler span continues the trace of the `send` that published its message, `receive` and `receiveNoWait` spans link to it, and `ack`, `commit` and `rollback` spans link to the messages they settle. The trace context travels in the `traceparent`, `tracestate` and `baggage` message properties; a `traceparent` set by the application is kept
- The `event_*` metrics of the Observability Standard for Event Integrations: `event_total`, `event_bytes_transferred_total`, `event_databinding_duration_seconds`, `event_inprogress` and `event_links_active`. With `AUTO_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE` the Solace API acknowledges a message when the listener returns, so a message whose handler failed still counts as `accepted`. A commit whose result the Solace API reports as unknown ends its messages' in-flight count without a settlement outcome, as the broker may or may not have committed them
- The `module`, `protocol`, `type`, `destination.template` and `host` tags on the runtime's metrics and spans of client calls and service methods

### Changed
- Updated the Solace JMS API (`sol-jms`) to 10.30.2 and Netty to 4.2.18.Final, replacing the `netty-codec` artifact with `netty-codec-base` and adding `netty-codec-compression` ([#9152](https://github.com/ballerina-platform/ballerina-library/issues/9152))
- Updated the minimum required Ballerina distribution to 2201.14.2 (Swan Lake Update 14) with Java 25 support
