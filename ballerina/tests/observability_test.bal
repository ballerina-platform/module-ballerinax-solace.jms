// Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/lang.runtime;
import ballerina/observe;
import ballerina/observe.mockextension;
import ballerina/test;

// Each test uses its own queues, so the series it asserts are its own
const OBS_AUTO_QUEUE = "obs-auto-queue";
const OBS_CLIENT_ACK_QUEUE = "obs-client-ack-queue";
const OBS_TX_QUEUE = "obs-tx-queue";
const OBS_BOUND_QUEUE = "obs-bound-queue";
const OBS_CLOSED_QUEUE = "obs-closed-queue";
const OBS_DIRECT_TOPIC = "obs/direct/topic";
const OBS_LISTENER_QUEUE = "obs-listener-queue";
const OBS_LISTENER_ERROR_QUEUE = "obs-listener-error-queue";
const OBS_LISTENER_BINDING_QUEUE = "obs-listener-binding-queue";
const OBS_LISTENER_ACK_QUEUE = "obs-listener-ack-queue";
const OBS_LISTENER_TX_QUEUE = "obs-listener-tx-queue";
const OBS_STOP_QUEUE = "obs-stop-queue";
const OBS_TRACED_QUEUE = "obs-traced-queue";

const string[] IDENTITY_TAGS = ["module", "protocol", "type", "server.address", "server.port"];
const string[] DESTINATION_TAGS = ["destination.template", "destination.kind"];
const string[] EVENT_SCOPED_TAGS = ["event.id", "event.position", "event.size", "event.created",
    "event.correlation_id", "event.redelivery_count", "event.batch_size", "destination.name"];

isolated map<int> obsReceived = {};
isolated string[] obsErrors = [];

// Declared with a name, so the mock tracer keeps its handler spans under a known service name
listener Listener obsTracedListener = check new (BROKER_URL, {
    messageVpn: MESSAGE_VPN,
    enableDynamicDurables: true,
    directTransport: false,
    auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
});

@ServiceConfig {
    queueName: OBS_TRACED_QUEUE
}
service "obs-traced" on obsTracedListener {
    remote function onMessage(Message message) returns error? {
        countReceived(OBS_TRACED_QUEUE, message);
    }
}

@test:BeforeGroups {
    value: ["observability"]
}
function drainObservabilityQueues() returns error? {
    // Drain what a killed earlier run left on the queues, before the listener tests attach their services
    foreach string queue in [OBS_AUTO_QUEUE, OBS_CLIENT_ACK_QUEUE, OBS_TX_QUEUE, OBS_BOUND_QUEUE, OBS_CLOSED_QUEUE,
            OBS_LISTENER_QUEUE, OBS_LISTENER_ERROR_QUEUE, OBS_LISTENER_BINDING_QUEUE, OBS_LISTENER_ACK_QUEUE,
            OBS_LISTENER_TX_QUEUE, OBS_STOP_QUEUE] {
        MessageConsumer consumer = check obsConsumer(queue, AUTO_ACKNOWLEDGE);
        Message? leftover = check consumer->receive(0.2);
        while leftover is Message {
            leftover = check consumer->receive(0.2);
        }
        check consumer->close();
    }
}

@test:Config {
    groups: ["observability"]
}
function testObservedPublishAndReceive() returns error? {
    MessageProducer producer = check obsProducer(OBS_AUTO_QUEUE);
    MessageConsumer consumer = check obsConsumer(OBS_AUTO_QUEUE, AUTO_ACKNOWLEDGE);
    map<string> queue = {"destination.template": OBS_AUTO_QUEUE, "type": "client"};
    float published = eventTotal(queue, {"event.stage": "published", "event.outcome": "success"});
    float received = eventTotal(queue, {"event.stage": "received", "event.outcome": "success"});
    float accepted = eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"});
    float outbound = metricSum("event_bytes_transferred_total", queue, {"direction": "outbound"});
    float inbound = metricSum("event_bytes_transferred_total", queue, {"direction": "inbound"});

    // 5 bytes as text, 5 as bytes, and 3 as a map: a two-byte key and a one-byte boolean
    check producer->send({payload: "hello"});
    check producer->send({payload: "hello".toBytes()});
    map<Value> content = {"on": true};
    check producer->send({payload: content});
    foreach int _ in 1 ... 2 {
        _ = check receiveOne(consumer);
    }
    _ = check receiveOne(consumer, noWait = true);

    test:assertEquals(eventTotal(queue, {"event.stage": "published", "event.outcome": "success",
        "handler.name": "none", "consumer.group": "none"}) - published, 3.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "received", "event.outcome": "success",
        "handler.name": "none"}) - received, 3.0);
    // The provider acknowledges an AUTO_ACKNOWLEDGE delivery itself
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"}) - accepted, 3.0);
    // Both sides of the broker count the same payload bytes
    test:assertEquals(metricSum("event_bytes_transferred_total", queue, {"direction": "outbound"}) - outbound, 13.0);
    test:assertEquals(metricSum("event_bytes_transferred_total", queue, {"direction": "inbound"}) - inbound, 13.0);
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    test:assertTrue(metricsNamed("event_databinding_duration_seconds", queue,
            {"handler.name": "none", "error.type": "none"}).length() > 0, "Data binding duration not recorded");

    // The runtime's own client metrics carry the connector's identity tags
    observe:Metric[] requests = metricsNamed("requests_total",
            {"protocol": "smf", "type": "client", "destination.template": OBS_AUTO_QUEUE});
    test:assertTrue(requests.length() > 0, "The runtime's client metrics are not tagged");
    test:assertTrue(requests[0].tags.hasKey("host"), "The runtime's client metrics have no host tag");
    string destinationName = consumer->destinationName();
    test:assertEquals(destinationName, OBS_AUTO_QUEUE);
    check producer->close();
    check consumer->close();
}

@test:Config {
    groups: ["observability"]
}
function testObservedClientAcknowledge() returns error? {
    MessageProducer producer = check obsProducer(OBS_CLIENT_ACK_QUEUE);
    MessageConsumer consumer = check obsConsumer(OBS_CLIENT_ACK_QUEUE, CLIENT_ACKNOWLEDGE);
    map<string> queue = {"destination.template": OBS_CLIENT_ACK_QUEUE, "type": "client"};
    float accepted = eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"});
    float released = eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"});

    check producer->send({payload: "first"});
    check producer->send({payload: "second"});
    _ = check receiveOne(consumer);
    Message second = check receiveOne(consumer);
    test:assertEquals(metricSum("event_inprogress", queue, {"inprogress.kind": "inflight"}), 2.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"}), accepted);

    // One acknowledge settles every message the session received, and only once
    check consumer->ack(second);
    check consumer->ack(second);
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"}) - accepted, 2.0);

    // A message still in flight when its consumer closes goes back to the broker
    check producer->send({payload: "third"});
    _ = check receiveOne(consumer);
    check consumer->close();
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released",
        "event.outcome_reason": "none"}) - released, 1.0);
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    check producer->close();
}

@test:Config {
    groups: ["observability"]
}
function testObservedTransactions() returns error? {
    MessageProducer producer = check obsProducer(OBS_TX_QUEUE, transacted = true);
    MessageConsumer consumer = check obsConsumer(OBS_TX_QUEUE, SESSION_TRANSACTED);
    map<string> queue = {"destination.template": OBS_TX_QUEUE, "type": "client"};
    float published = eventTotal(queue, {"event.stage": "published"});
    float accepted = eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"});
    float released = eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"});

    // Sends in a transaction are published when it commits, and not at all when it rolls back
    check producer->send({payload: "rolled back"});
    check producer->'rollback();
    test:assertEquals(eventTotal(queue, {"event.stage": "published"}), published);
    check producer->send({payload: "one"});
    check producer->send({payload: "two"});
    test:assertEquals(eventTotal(queue, {"event.stage": "published"}), published);
    check producer->'commit();
    test:assertEquals(eventTotal(queue, {"event.stage": "published", "event.outcome": "success"}) - published, 2.0);

    // A rollback releases what the transaction received; the redelivery is accepted when it commits
    _ = check receiveOne(consumer);
    test:assertEquals(metricSum("event_inprogress", queue), 1.0);
    check consumer->'rollback();
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"}) - released, 1.0);
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    _ = check receiveOne(consumer);
    _ = check receiveOne(consumer);
    check consumer->'commit();
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "accepted"}) - accepted, 2.0);
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    check producer->close();
    check consumer->close();
}

@test:Config {
    groups: ["observability"]
}
function testObservedClientBindingFailure() returns error? {
    MessageProducer producer = check obsProducer(OBS_BOUND_QUEUE);
    MessageConsumer consumer = check obsConsumer(OBS_BOUND_QUEUE, CLIENT_ACKNOWLEDGE);
    map<string> queue = {"destination.template": OBS_BOUND_QUEUE, "type": "client"};
    // Baselines: the message this test leaves on the broker is drained, and counted, before it runs again
    float received = eventTotal(queue, {"event.stage": "received", "event.outcome": "success"});
    float skipped = eventTotal(queue, {"event.stage": "received", "event.outcome": "skipped"});
    float released = eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"});
    check producer->send({payload: "not a number"});
    record {|*Message; int payload;|}|Error? result = consumer->receive(5.0);
    test:assertTrue(result is Error, "A text payload cannot bind to int");

    test:assertEquals(eventTotal(queue, {"event.stage": "received", "event.outcome": "success"}) - received, 1.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "received", "event.outcome": "skipped",
        "event.outcome_reason": "validation_failed"}) - skipped, 1.0);
    test:assertTrue(metricsNamed("event_databinding_duration_seconds", queue,
            {"error.type": "BallerinaSolaceDatabindingException"}).length() > 0, "The failed binding is not recorded");
    // The connector does not settle it: it stays in flight until the session acknowledges or closes
    test:assertEquals(metricSum("event_inprogress", queue), 1.0);
    check consumer->close();
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"}) - released, 1.0);
    check producer->close();
}

@test:Config {
    groups: ["observability"]
}
function testObservedFailuresAfterClose() returns error? {
    map<string> queue = {"destination.template": OBS_CLOSED_QUEUE, "type": "client"};
    float failedSends = eventTotal(queue, {"event.stage": "published", "event.outcome": "failure"});
    float sent = eventTotal(queue, {"event.stage": "published", "event.outcome": "success"});
    float settled = eventTotal(queue, {"event.stage": "settled"});
    float released = eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"});
    MessageProducer producer = check obsProducer(OBS_CLOSED_QUEUE);
    check producer->send({payload: "sent"});
    // Not transacted, so there is nothing to end
    Error? failure1 = producer->'commit();
    test:assertTrue(failure1 is Error, "A commit needs a transacted session");
    Error? failure2 = producer->'rollback();
    test:assertTrue(failure2 is Error, "A rollback needs a transacted session");
    check producer->close();
    Error? failure3 = producer->send({payload: "after close"});
    test:assertTrue(failure3 is Error, "A send on a closed producer should fail");
    test:assertEquals(eventTotal(queue, {"event.stage": "published", "event.outcome": "failure"}) - failedSends, 1.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "published", "event.outcome": "success"}) - sent, 1.0);

    MessageConsumer consumer = check obsConsumer(OBS_CLOSED_QUEUE, SESSION_TRANSACTED);
    _ = check receiveOne(consumer);
    check consumer->close();
    Error? failure4 = consumer->'commit();
    test:assertTrue(failure4 is Error, "A commit on a closed session should fail");
    Error? failure5 = consumer->'rollback();
    test:assertTrue(failure5 is Error, "A rollback on a closed session should fail");
    // The close released the message, so the failed commit does not count it again
    test:assertEquals(eventTotal(queue, {"event.stage": "settled"}) - settled, 1.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"}) - released, 1.0);

    MessageProducer noDestination = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    map<string> none = {"destination.template": "none", "type": "client", "event.stage": "published"};
    float failed = eventTotal(none, {"event.outcome": "failure"});
    Error? failure6 = noDestination->send({payload: "nowhere"});
    test:assertTrue(failure6 is Error, "A send needs a destination");
    test:assertEquals(eventTotal(none, {"event.outcome": "failure"}) - failed, 1.0);
    check noDestination->close();
}

@test:Config {
    groups: ["observability"]
}
function testDirectMessagesAreNeverSettled() returns error? {
    MessageConsumer consumer = check new (BROKER_URL, {
        subscriptionConfig: {topicName: OBS_DIRECT_TOPIC, ackMode: CLIENT_ACKNOWLEDGE},
        messageVpn: MESSAGE_VPN,
        directTransport: true,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    MessageProducer producer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        directTransport: true,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    check producer->send({payload: "direct", deliveryMode: NON_PERSISTENT}, {topicName: OBS_DIRECT_TOPIC});
    Message message = check receiveOne(consumer);
    check consumer->ack(message);
    map<string> topic = {"destination.template": OBS_DIRECT_TOPIC, "destination.kind": "topic"};
    test:assertEquals(eventTotal(topic, {"event.stage": "published", "event.outcome": "success"}), 1.0);
    test:assertEquals(eventTotal(topic, {"event.stage": "received", "event.outcome": "success"}), 1.0);
    test:assertEquals(eventTotal(topic, {"event.stage": "settled"}), 0.0);
    test:assertEquals(metricSum("event_inprogress", topic), 0.0);
    check consumer->close();
    check producer->close();
}

@test:Config {
    groups: ["observability"]
}
function testObservedLinks() returns error? {
    // A port no other test uses, so the gauge is this test's alone
    string url = "smf://localhost:55003";
    map<string> 'client = {"type": "client", "link.kind": "connection", "server.address": "localhost",
        "server.port": "55003"};
    map<string> 'listener = {"type": "listener", "link.kind": "connection", "server.address": "localhost",
        "server.port": "55003"};
    float clientLinks = metricSum("event_links_active", 'client);
    MessageProducer producer = check new (url, {
        messageVpn: MESSAGE_VPN,
        compressionLevel: 5,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    test:assertEquals(metricSum("event_links_active", 'client) - clientLinks, 1.0);
    check producer->close();
    test:assertEquals(metricSum("event_links_active", 'client), clientLinks);

    float listenerLinks = metricSum("event_links_active", 'listener);
    Listener linkListener = check new (url, {
        messageVpn: MESSAGE_VPN,
        compressionLevel: 5,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    test:assertEquals(metricSum("event_links_active", 'listener) - listenerLinks, 1.0);
    check linkListener.'start();
    check linkListener.gracefulStop();
    test:assertEquals(metricSum("event_links_active", 'listener), listenerLinks);

    // A client that never connected leaves its series at 0, not missing
    MessageProducer|Error unreachable = new ("smf://localhost:55999", {
        messageVpn: MESSAGE_VPN,
        connectTimeout: 2,
        retryConfig: {connectRetries: 0, connectRetriesPerHost: 0},
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });
    test:assertTrue(unreachable is Error, "Nothing listens on this port");
    observe:Metric[] links = metricsNamed("event_links_active", {"server.port": "55999"});
    test:assertEquals(links.length(), 1);
    test:assertEquals(metricSum("event_links_active", {"server.port": "55999"}), 0.0);
}

@test:Config {
    groups: ["observability"]
}
function testObservedAutoAckListener() returns error? {
    Listener obsListener = check newObsListener();
    Service failing = @ServiceConfig {
        queueName: OBS_LISTENER_ERROR_QUEUE
    } service object {
        remote function onMessage(Message message) returns error? {
            countReceived(OBS_LISTENER_ERROR_QUEUE, message);
            if message.payload == "panic" {
                panic error("handler panicked");
            }
            return error("handler failed");
        }

        remote function onError(Error err) returns error? {
            recordError(err);
        }
    };
    Service succeeding = @ServiceConfig {
        queueName: OBS_LISTENER_QUEUE
    } service object {
        remote function onMessage(Message message) returns error? {
            countReceived(OBS_LISTENER_QUEUE, message);
        }
    };
    check obsListener.attach(failing);
    check obsListener.attach(succeeding);
    check obsListener.'start();
    check sendAll(OBS_LISTENER_QUEUE, "one", "two", "three");
    check sendAll(OBS_LISTENER_ERROR_QUEUE, "error", "panic");

    map<string> queue = {"destination.template": OBS_LISTENER_QUEUE, "type": "listener"};
    map<string> errorQueue = {"destination.template": OBS_LISTENER_ERROR_QUEUE, "type": "listener"};
    test:assertTrue(waitForTotal(queue, {"event.stage": "settled", "event.outcome": "accepted",
        "handler.name": "onMessage"}, 3.0), "Three messages were not settled");
    test:assertEquals(eventTotal(queue, {"event.stage": "received", "event.outcome": "success",
        "handler.name": "none"}), 3.0);
    // The provider acknowledges when the listener returns, also when the handler failed
    test:assertTrue(waitForTotal(errorQueue, {"event.stage": "settled", "event.outcome": "accepted"}, 2.0),
            "The messages whose handler failed were not settled");
    test:assertEquals(eventTotal(errorQueue, {"event.stage": "settled"}), 2.0);
    test:assertTrue(waitForNoneInflight(queue), "Messages are still in flight");
    test:assertTrue(waitForNoneInflight(errorQueue), "Messages whose handler failed are still in flight");
    test:assertTrue(metricsNamed("event_databinding_duration_seconds", queue,
            {"handler.name": "onMessage", "error.type": "none"}).length() > 0, "Data binding duration not recorded");
    observe:Metric[] requests = metricsNamed("requests_total", queue, {"protocol": "smf"});
    test:assertTrue(requests.length() > 0, "The runtime's handler metrics are not tagged");
    test:assertTrue(requests[0].tags.hasKey("host"), "The runtime's handler metrics have no host tag");
    check obsListener.detach(succeeding);
    check obsListener.gracefulStop();
}

@test:Config {
    groups: ["observability"]
}
function testObservedListenerBindingFailure() returns error? {
    Listener obsListener = check newObsListener();
    Service bindingService = @ServiceConfig {
        ackMode: CLIENT_ACKNOWLEDGE,
        queueName: OBS_LISTENER_BINDING_QUEUE
    } service object {
        remote function onMessage(record {|*Message; int payload;|} message) returns error? {
            countReceived(OBS_LISTENER_BINDING_QUEUE, message);
        }

        remote function onError(Error err) returns error? {
            recordError(err);
        }
    };
    check obsListener.attach(bindingService);
    check obsListener.'start();
    check sendAll(OBS_LISTENER_BINDING_QUEUE, "not a number");

    map<string> queue = {"destination.template": OBS_LISTENER_BINDING_QUEUE, "type": "listener"};
    test:assertTrue(waitForTotal(queue, {"event.stage": "received", "event.outcome": "skipped",
        "event.outcome_reason": "validation_failed"}, 1.0), "The message was not skipped");
    test:assertEquals(eventTotal(queue, {"event.stage": "received", "event.outcome": "success"}), 1.0);
    test:assertTrue(metricsNamed("event_databinding_duration_seconds", queue, {"handler.name": "onMessage",
        "error.type": "BallerinaSolaceDatabindingException"}).length() > 0, "The failed binding is not recorded");
    test:assertEquals(receivedCount(OBS_LISTENER_BINDING_QUEUE), 0);
    test:assertEquals(metricSum("event_inprogress", queue), 1.0);
    check obsListener.immediateStop();
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"}), 1.0);
}

@test:Config {
    groups: ["observability"]
}
function testObservedCallerSettlement() returns error? {
    Listener obsListener = check newObsListener();
    Service ackService = @ServiceConfig {
        ackMode: CLIENT_ACKNOWLEDGE,
        queueName: OBS_LISTENER_ACK_QUEUE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            countReceived(OBS_LISTENER_ACK_QUEUE, message);
            if message.payload == "ack" {
                check caller->ack(message);
            }
        }
    };
    Service txService = @ServiceConfig {
        ackMode: SESSION_TRANSACTED,
        queueName: OBS_LISTENER_TX_QUEUE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            countReceived(OBS_LISTENER_TX_QUEUE, message);
            if message.redelivered == true {
                check caller->'commit();
            } else {
                check caller->'rollback();
            }
        }
    };
    check obsListener.attach(ackService);
    check obsListener.attach(txService);
    check obsListener.'start();

    // The first message is held, and settled by the acknowledge of the second
    map<string> ackQueue = {"destination.template": OBS_LISTENER_ACK_QUEUE, "type": "listener"};
    check sendAll(OBS_LISTENER_ACK_QUEUE, "hold", "ack");
    test:assertTrue(waitForTotal(ackQueue, {"event.stage": "settled", "event.outcome": "accepted",
        "handler.name": "onMessage"}, 2.0), "The acknowledge did not settle two messages");
    test:assertTrue(waitForNoneInflight(ackQueue), "Messages are still in flight");

    // Rolled back on the first delivery and committed on the second
    map<string> txQueue = {"destination.template": OBS_LISTENER_TX_QUEUE, "type": "listener"};
    check sendAll(OBS_LISTENER_TX_QUEUE, "transacted");
    test:assertTrue(waitForTotal(txQueue, {"event.stage": "settled", "event.outcome": "accepted"}, 1.0),
            "The commit did not settle the message");
    test:assertEquals(eventTotal(txQueue, {"event.stage": "settled", "event.outcome": "released"}), 1.0);
    test:assertEquals(eventTotal(txQueue, {"event.stage": "received", "event.outcome": "success"}), 2.0);
    test:assertTrue(waitForNoneInflight(txQueue), "Messages are still in flight");
    check obsListener.gracefulStop();
}

@test:Config {
    groups: ["observability"]
}
function testListenerStopReleasesItsMessages() returns error? {
    Listener obsListener = check newObsListener();
    Service holding = @ServiceConfig {
        ackMode: CLIENT_ACKNOWLEDGE,
        queueName: OBS_STOP_QUEUE
    } service object {
        remote function onMessage(Message message) returns error? {
            countReceived(OBS_STOP_QUEUE, message);
        }
    };
    check obsListener.attach(holding);
    check obsListener.'start();
    check sendAll(OBS_STOP_QUEUE, "one", "two");
    test:assertTrue(waitUntil(isolated function() returns boolean => receivedCount(OBS_STOP_QUEUE) == 2),
            "The listener did not get two messages");
    map<string> queue = {"destination.template": OBS_STOP_QUEUE, "type": "listener"};
    test:assertEquals(metricSum("event_inprogress", queue), 2.0);
    check obsListener.gracefulStop();
    test:assertEquals(metricSum("event_inprogress", queue), 0.0);
    test:assertEquals(eventTotal(queue, {"event.stage": "settled", "event.outcome": "released"}), 2.0);
}

@test:Config {
    groups: ["observability"],
    dependsOn: [testObservedPublishAndReceive, testObservedAutoAckListener]
}
function testObservedMetricTagSets() {
    assertTagSet("event_total", [...IDENTITY_TAGS, ...DESTINATION_TAGS, "consumer.group", "destination.partition",
        "event.stage", "event.outcome", "event.outcome_reason", "handler.name", "event.type", "event.backfill"]);
    assertTagSet("event_bytes_transferred_total", [...IDENTITY_TAGS, ...DESTINATION_TAGS, "direction"]);
    assertTagSet("event_databinding_duration_seconds", [...IDENTITY_TAGS, ...DESTINATION_TAGS, "handler.name",
        "error.type"]);
    assertTagSet("event_inprogress", [...IDENTITY_TAGS, ...DESTINATION_TAGS, "consumer.group",
        "destination.partition", "inprogress.kind"]);
    assertTagSet("event_links_active", [...IDENTITY_TAGS, "destination.template", "link.kind"]);
}

@test:Config {
    groups: ["observability", "observability-spans"]
}
function testSpansOfEveryDelivery() returns error? {
    final int before = receivedCount(OBS_TRACED_QUEUE);
    check sendAll(OBS_TRACED_QUEUE, "traced 1", "traced 2", "traced 3");
    test:assertTrue(waitUntil(isolated function() returns boolean => receivedCount(OBS_TRACED_QUEUE) >= before + 3),
            "The listener did not get three messages");
    mockextension:Span[] sends = clientSpans("MessageProducer:send", OBS_TRACED_QUEUE);
    test:assertEquals(sends.length(), 3, "Expected a send span per message");
    foreach mockextension:Span send in sends {
        final string eventId = send.tags["event.id"] ?: "";
        test:assertNotEquals(eventId, "", "A send span has no event.id");
        // Every delivery, not only the first, gets a handler span with the connector's tags. The mock tracer
        // propagates no trace context, so parents and links are checked against a real tracer instead.
        test:assertTrue(waitUntil(isolated function() returns boolean => handlerSpans(eventId).length() == 1),
                "A delivery has no handler span");
        mockextension:Span handler = handlerSpans(eventId)[0];
        test:assertEquals(handler.tags["module"], "solace.jms");
        test:assertEquals(handler.tags["protocol"], "smf");
        test:assertEquals(handler.tags["type"], "listener");
        test:assertEquals(handler.tags["server.address"], "localhost");
        test:assertEquals(handler.tags["destination.name"], OBS_TRACED_QUEUE);
        test:assertEquals(handler.tags["destination.kind"], "queue");
        test:assertEquals(handler.tags["event.size"], "8");
        test:assertEquals(handler.tags["event.size"], send.tags["event.size"]);
        test:assertEquals(handler.tags["event.created"], send.tags["event.created"]);
        test:assertEquals(send.tags["module"], "solace.jms");
        test:assertEquals(send.tags["type"], "client");
    }
}

@test:Config {
    groups: ["observability", "observability-spans"],
    dependsOn: [testObservedClientAcknowledge, testObservedTransactions, testObservedFailuresAfterClose]
}
function testSettlementSpans() {
    mockextension:Span[] acks = clientSpans("MessageConsumer:ack", OBS_CLIENT_ACK_QUEUE);
    test:assertEquals(acks.length(), 2);
    test:assertEquals(acks.filter(span => span.tags["event.stage"] == "settled"
            && span.tags["event.outcome"] == "accepted" && span.tags["event.batch_size"] == "2").length(), 1,
            "No acknowledge span settles the session's two messages");
    test:assertEquals(acks.filter(span => span.tags.hasKey("event.stage")).length(), 1,
            "An acknowledge that settled nothing is tagged as a settlement");

    assertTransactionSpan("MessageProducer:commit", "committed", "2");
    assertTransactionSpan("MessageProducer:rollback", "rolled_back", "1");
    assertTransactionSpan("MessageConsumer:commit", "committed", "2");
    assertTransactionSpan("MessageConsumer:rollback", "rolled_back", "1");

    // A commit with no transaction to end is an error, not a settlement
    mockextension:Span[] failed = clientSpans("MessageProducer:commit", OBS_CLOSED_QUEUE);
    test:assertEquals(failed.length(), 1);
    test:assertFalse(failed[0].tags.hasKey("event.outcome"));
    test:assertEquals(failed[0].tags["error"], "true");
}

function assertTransactionSpan(string operation, string outcome, string batchSize) {
    mockextension:Span[] spans = clientSpans(operation, OBS_TX_QUEUE);
    test:assertEquals(spans.length(), 1, operation);
    test:assertEquals(spans[0].tags["event.stage"], "settled", operation);
    test:assertEquals(spans[0].tags["event.outcome"], outcome, operation);
    test:assertEquals(spans[0].tags["event.batch_size"], batchSize, operation);
}

function obsProducer(string queue, boolean transacted = false) returns MessageProducer|Error =>
    new (BROKER_URL, {
        destination: {queueName: queue},
        transacted,
        messageVpn: MESSAGE_VPN,
        enableDynamicDurables: true,
        directTransport: false,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });

function obsConsumer(string queue, AcknowledgementMode ackMode) returns MessageConsumer|Error =>
    new (BROKER_URL, {
        subscriptionConfig: {queueName: queue, ackMode},
        messageVpn: MESSAGE_VPN,
        enableDynamicDurables: true,
        directTransport: false,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });

function newObsListener() returns Listener|Error =>
    new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        enableDynamicDurables: true,
        directTransport: false,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD}
    });

function sendAll(string queue, string... payloads) returns error? {
    MessageProducer producer = check obsProducer(queue);
    foreach string payload in payloads {
        check producer->send({payload});
    }
    check producer->close();
}

function receiveOne(MessageConsumer consumer, boolean noWait = false) returns Message|error {
    if !noWait {
        Message? message = check consumer->receive(5.0);
        return message ?: error("Expected a message");
    }
    foreach int _ in 1 ... 50 {
        Message? message = check consumer->receiveNoWait();
        if message is Message {
            return message;
        }
        runtime:sleep(0.1);
    }
    return error("Expected a message without waiting");
}

isolated function countReceived(string queue, Message message) {
    int deliveries = message.payload is () ? 0 : 1;
    lock {
        obsReceived[queue] = (obsReceived[queue] ?: 0) + deliveries;
    }
}

isolated function receivedCount(string queue) returns int {
    lock {
        return obsReceived[queue] ?: 0;
    }
}

isolated function recordError(Error err) {
    lock {
        obsErrors.push(err.message());
    }
}

isolated function eventTotal(map<string> filter, map<string> moreTags = {}) returns float =>
    metricSum("event_total", filter, moreTags);

isolated function waitForTotal(map<string> filter, map<string> moreTags, float expected) returns boolean {
    final readonly & map<string> tags = filter.cloneReadOnly();
    final readonly & map<string> more = moreTags.cloneReadOnly();
    return waitUntil(isolated function() returns boolean => eventTotal(tags, more) >= expected);
}

// A settlement is counted just before its messages leave the gauge, so a test that waited for the count waits for both
isolated function waitForNoneInflight(map<string> filter) returns boolean {
    final readonly & map<string> tags = filter.cloneReadOnly();
    return waitUntil(isolated function() returns boolean => metricSum("event_inprogress", tags) == 0.0);
}

isolated function metricSum(string name, map<string> filter, map<string> moreTags = {}) returns float {
    float total = 0.0;
    foreach observe:Metric metric in metricsNamed(name, filter, moreTags) {
        int|float value = metric.value;
        total += value is int ? <float>value : value;
    }
    return total;
}

// The connector's metrics with the given name whose tags include both filters
isolated function metricsNamed(string name, map<string> filter, map<string> moreTags = {}) returns observe:Metric[] {
    observe:Metric[] matching = [];
    foreach observe:Metric metric in observe:getAllMetrics() {
        if metric.name == name && metric.tags["module"] == "solace.jms" && hasTags(metric.tags, filter)
                && hasTags(metric.tags, moreTags) {
            matching.push(metric);
        }
    }
    return matching;
}

isolated function hasTags(map<string> tags, map<string> expected) returns boolean {
    foreach [string, string] [key, value] in expected.entries() {
        if tags[key] != value {
            return false;
        }
    }
    return true;
}

isolated function assertTagSet(string name, string[] expected) {
    observe:Metric[] metrics = metricsNamed(name, {});
    test:assertTrue(metrics.length() > 0, string `No ${name} series`);
    foreach observe:Metric metric in metrics {
        test:assertEquals(metric.tags.keys().sort(), expected.sort(), string `Unexpected tags on ${name}`);
        foreach string tag in EVENT_SCOPED_TAGS {
            test:assertFalse(metric.tags.hasKey(tag), string `${name} carries the event-scoped tag ${tag}`);
        }
    }
}

// The mock tracer keeps the spans of client calls made by tests under the default service name
isolated function clientSpans(string operation, string queue) returns mockextension:Span[] =>
    from mockextension:Span span in mockextension:getFinishedSpans("Ballerina")
    where span.operationName.endsWith(operation) && span.tags["destination.template"] == queue
    select span;

isolated function handlerSpans(string eventId) returns mockextension:Span[] =>
    from mockextension:Span span in mockextension:getFinishedSpans("obs-traced")
    where span.tags["handler.name"] == "onMessage" && span.tags["event.id"] == eventId
    select span;

isolated function waitUntil(isolated function () returns boolean condition, decimal timeoutSeconds = 15)
        returns boolean {
    decimal waited = 0;
    while waited < timeoutSeconds {
        if condition() {
            return true;
        }
        runtime:sleep(0.2);
        waited += 0.2d;
    }
    return condition();
}
