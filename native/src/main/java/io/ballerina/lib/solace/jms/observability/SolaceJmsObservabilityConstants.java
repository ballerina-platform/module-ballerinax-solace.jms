/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.solace.jms.observability;

/**
 * Metric names, tag keys and tag values of the Observability Standard for Event Integrations.
 */
public final class SolaceJmsObservabilityConstants {

    // No module prefix: the module is a tag, so one query spans every event connector
    static final String METRIC_EVENTS = "event_total";
    static final String METRIC_EVENTS_DESC = "Events finishing each stage of their lifecycle";
    static final String METRIC_BYTES_TRANSFERRED = "event_bytes_transferred_total";
    static final String METRIC_BYTES_TRANSFERRED_DESC = "Total payload bytes moved";
    static final String METRIC_DATABINDING_DURATION = "event_databinding_duration_seconds";
    static final String METRIC_DATABINDING_DURATION_DESC =
            "Time taken to bind a received payload to the handler's type";
    static final String METRIC_INPROGRESS = "event_inprogress";
    static final String METRIC_INPROGRESS_DESC = "Events taken from the source but not yet finished";
    static final String METRIC_LINKS_ACTIVE = "event_links_active";
    static final String METRIC_LINKS_ACTIVE_DESC = "Connections to the Solace broker that are currently up";

    // Universal tags
    static final String TAG_ERROR_TYPE = "error.type";
    static final String TAG_SERVER_ADDRESS = "server.address";
    static final String TAG_SERVER_PORT = "server.port";

    // Identity tags
    static final String TAG_MODULE = "module";
    static final String TAG_PROTOCOL = "protocol";
    static final String TAG_TYPE = "type";
    static final String TAG_DIRECTION = "direction";
    static final String TAG_HOST = "host";

    // Destination tags
    static final String TAG_DESTINATION_TEMPLATE = "destination.template";
    static final String TAG_DESTINATION_KIND = "destination.kind";
    static final String TAG_DESTINATION_NAME = "destination.name";
    static final String TAG_CONSUMER_GROUP = "consumer.group";
    static final String TAG_DESTINATION_PARTITION = "destination.partition";

    // Classification tags
    static final String TAG_EVENT_STAGE = "event.stage";
    static final String TAG_EVENT_OUTCOME = "event.outcome";
    static final String TAG_EVENT_OUTCOME_REASON = "event.outcome_reason";
    static final String TAG_HANDLER_NAME = "handler.name";
    static final String TAG_EVENT_TYPE = "event.type";
    static final String TAG_EVENT_BACKFILL = "event.backfill";
    static final String TAG_INPROGRESS_KIND = "inprogress.kind";
    static final String TAG_LINK_KIND = "link.kind";

    // Event-scoped tags, recorded on spans only
    static final String TAG_EVENT_ID = "event.id";
    static final String TAG_EVENT_CORRELATION_ID = "event.correlation_id";
    static final String TAG_EVENT_SIZE = "event.size";
    static final String TAG_EVENT_POSITION = "event.position";
    static final String TAG_EVENT_CREATED = "event.created";
    static final String TAG_EVENT_REDELIVERY_COUNT = "event.redelivery_count";
    static final String TAG_EVENT_BATCH_SIZE = "event.batch_size";

    /** Value of a tag that does not apply, so every increment of a metric has the same keys. */
    public static final String NONE = "none";
    static final String OTHER_ERROR = "_OTHER";

    static final String MODULE_SOLACE_JMS = "solace.jms";
    // Solace Message Format, the broker's wire protocol, over TCP, TLS or WebSockets
    static final String PROTOCOL_SMF = "smf";
    static final String TYPE_CLIENT = "client";
    static final String TYPE_LISTENER = "listener";
    public static final String DESTINATION_KIND_QUEUE = "queue";
    public static final String DESTINATION_KIND_TOPIC = "topic";
    static final String EVENT_TYPE_MESSAGE = "message";
    public static final String HANDLER_ON_MESSAGE = "onMessage";
    public static final String HANDLER_ON_ERROR = "onError";

    static final String DIRECTION_INBOUND = "inbound";
    static final String DIRECTION_OUTBOUND = "outbound";

    static final String STAGE_RECEIVED = "received";
    static final String STAGE_PUBLISHED = "published";
    static final String STAGE_SETTLED = "settled";

    static final String OUTCOME_SUCCESS = "success";
    static final String OUTCOME_FAILURE = "failure";
    static final String OUTCOME_SKIPPED = "skipped";
    static final String OUTCOME_ACCEPTED = "accepted";
    static final String OUTCOME_RELEASED = "released";
    // Span-only outcomes of a commit or rollback
    static final String OUTCOME_COMMITTED = "committed";
    static final String OUTCOME_ROLLED_BACK = "rolled_back";
    // A commit whose result the Solace API reports as unknown: the broker may or may not have committed it
    static final String OUTCOME_UNKNOWN = "unknown";

    public static final String REASON_VALIDATION_FAILED = "validation_failed";
    static final String REASON_ACK_FAILED = "ack_failed";
    static final String REASON_COMMIT_FAILED = "commit_failed";

    static final String INPROGRESS_INFLIGHT = "inflight";
    static final String LINK_CONNECTION = "connection";

    static final int MAX_SPAN_LINKS = 128;

    static final String PORT_SMF = "55555";
    static final String PORT_SMF_TLS = "55443";
    static final String PORT_HTTP = "80";
    static final String PORT_HTTPS = "443";

    private SolaceJmsObservabilityConstants() {
    }
}
