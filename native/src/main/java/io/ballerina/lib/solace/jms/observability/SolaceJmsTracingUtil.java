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

import com.solacesystems.jcsmp.ReplicationGroupMessageId;
import com.solacesystems.jms.message.SolMessage;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.Topic;

import static io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants.NONE;

/**
 * Distributed tracing of the connector: tags the runtime's spans of client calls and handler runs, carries trace
 * context in message properties, and links spans to the messages they concern. No method throws, so tracing never
 * affects messaging.
 */
public final class SolaceJmsTracingUtil {

    static final String TRACEPARENT = "traceparent";

    private static final Logger LOGGER = Logger.getLogger(SolaceJmsTracingUtil.class.getName());
    private static final List<String> TRACE_HEADERS = List.of(TRACEPARENT, "tracestate", "baggage");

    private SolaceJmsTracingUtil() {
    }

    /**
     * Tags the client call running now and returns its observer context, or {@code null} when it is not observed.
     * Call it on the calling strand, to which the context belongs.
     */
    public static ObserverContext startCall(Environment env, SolaceJmsEventObserver observer) {
        return startCall(env, observer, null, null);
    }

    /**
     * Tags the client call running now with the destination it sends to and returns its observer context.
     */
    public static ObserverContext startCall(Environment env, SolaceJmsEventObserver observer, String destination,
                                            String destinationKind) {
        ObserverContext context = observer.tagRuntimeCall(env, destination);
        BSpan span = spanOf(context);
        if (span != null) {
            try {
                Map<String, String> tags = standardSpanTags(observer);
                if (destination != null && !NONE.equals(destination)) {
                    tags.put(SolaceJmsObservabilityConstants.TAG_DESTINATION_NAME, destination);
                    tags.put(SolaceJmsObservabilityConstants.TAG_DESTINATION_KIND, destinationKind);
                }
                span.addTags(tags);
            } catch (Throwable t) {
                LOGGER.log(Level.FINE, "Failed to tag a Solace JMS call", t);
            }
        }
        return context;
    }

    /**
     * Adds the trace context of a send to the properties of the outgoing message.
     */
    public static void injectTraceContext(ObserverContext context, Message message) {
        BSpan span = spanOf(context);
        if (span == null) {
            return;
        }
        try {
            inject(span.extractContextAsHttpHeaders(), message);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to inject the trace context into a Solace JMS message", t);
        }
    }

    // A trace context the application set wins as a whole, so the properties never describe two spans
    static void inject(Map<String, String> traceContext, Message message) throws JMSException {
        if (message.propertyExists(TRACEPARENT)) {
            return;
        }
        for (Map.Entry<String, String> header : traceContext.entrySet()) {
            String value = header.getValue();
            if (value != null && !value.isEmpty() && !message.propertyExists(header.getKey())) {
                message.setStringProperty(header.getKey(), value);
            }
        }
    }

    /**
     * Tags the span of a send with the message it sent, and keeps the span for a commit to link to. Call it after the
     * send, which sets the message id and timestamp.
     */
    public static void tracePublish(ObserverContext context, SolaceJmsEventObserver observer, Message message,
                                    long size) {
        BSpan span = spanOf(context);
        if (span == null) {
            return;
        }
        try {
            span.addTags(messageTags(message, size));
            observer.addSpanSource(new SolaceJmsPendingWork.SpanSource(span.extractContextAsHttpHeaders(), Map.of(),
                    identityTags(message)));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace JMS publish", t);
        }
    }

    /**
     * Tags the span of a receive call with the message it returned and links it to the span that published the
     * message: the receive span has its own parent, the caller's code. The span is kept for the settlement of the
     * message to link to.
     *
     * @param work what {@link SolaceJmsEventObserver#received} returned for the message
     */
    public static void traceReceive(ObserverContext context, SolaceJmsEventObserver observer, Message message,
                                    SolaceJmsPendingWork work) {
        BSpan span = spanOf(context);
        if (span == null) {
            return;
        }
        try {
            span.addTags(deliveryTags(observer, message));
            Map<String, String> publishContext = traceHeadersOf(message);
            Map<String, String> identity = identityTags(message);
            if (!publishContext.isEmpty()) {
                new SolaceJmsSpanLink(publishContext, identity).addTo(span);
            }
            observer.addSpanSource(work, new SolaceJmsPendingWork.SpanSource(span.extractContextAsHttpHeaders(),
                    publishContext, identity));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace JMS receive", t);
        }
    }

    /**
     * Creates the observer context of a handler run, for the strand properties. With tracing on, the runtime starts
     * the handler span from it as a child of the span that published the message; with only metrics on, it tags the
     * runtime's handler metrics.
     *
     * @param message the message the handler runs for, or {@code null} when there is none
     * @param work    what {@link SolaceJmsEventObserver#received} returned for the message, or {@code null} when the
     *                handler does not settle it
     * @return the context, or {@code null} when observability is off
     */
    public static ObserverContext createHandlerContext(SolaceJmsEventObserver observer, String handlerName,
                                                       Message message, SolaceJmsPendingWork work) {
        if (!observer.isEnabled()) {
            return null;
        }
        try {
            if (!ObserveUtils.isTracingEnabled()) {
                ObserverContext context = new ObserverContext();
                observer.tagRuntimeContext(context, null);
                return context;
            }
            Map<String, String> spanTags = standardSpanTags(observer);
            // Span only: the runtime's handler metrics already name the handler
            spanTags.put(SolaceJmsObservabilityConstants.TAG_HANDLER_NAME, handlerName);
            Map<String, String> publishContext = Map.of();
            if (message != null) {
                spanTags.putAll(deliveryTags(observer, message));
                publishContext = traceHeadersOf(message);
            }
            ObserverContext context = new SolaceJmsDeliveryObserverContext(publishContext, spanTags);
            observer.tagRuntimeContext(context, null);
            if (message != null && work != null) {
                observer.addSpanSource(work, new SolaceJmsPendingWork.SpanSource(context, publishContext,
                        identityTags(message)));
            }
            return context;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to create the observer context of a Solace JMS handler", t);
            return null;
        }
    }

    /**
     * Tags the span of an acknowledgement and links it to the spans that published and handed out each message it
     * settled, except its own parent.
     *
     * @param outcome the outcome {@link SolaceJmsEventObserver#acknowledged} recorded, or {@code null} when the call
     *                settled nothing
     */
    public static void traceAcknowledge(ObserverContext context, Message message, String outcome,
                                        SolaceJmsPendingWork work) {
        BSpan span = spanOf(context);
        if (span == null) {
            return;
        }
        try {
            Map<String, String> tags = identityTags(message);
            if (outcome != null) {
                tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_STAGE,
                        SolaceJmsObservabilityConstants.STAGE_SETTLED);
                tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME, outcome);
                if (SolaceJmsObservabilityConstants.OUTCOME_RELEASED.equals(outcome)) {
                    tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME_REASON,
                            SolaceJmsObservabilityConstants.REASON_ACK_FAILED);
                }
                if (work.received() > 1) {
                    tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(work.received()));
                }
                linksOf(work, true, parentContextOf(context)).forEach(link -> link.addTo(span));
            }
            span.addTags(tags);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace JMS acknowledgement", t);
        }
    }

    /**
     * Tags the span of a commit or rollback with its outcome and the number of messages it covered, and links it to
     * the span of each operation in the transaction, except its own parent.
     *
     * @param outcome the outcome the observer recorded, or {@code null} when no transaction ended
     * @param failed  whether the call failed
     */
    public static void traceTransactionEnd(ObserverContext context, String outcome, boolean failed,
                                           SolaceJmsPendingWork work) {
        BSpan span = spanOf(context);
        if (span == null || outcome == null) {
            return;
        }
        try {
            Map<String, String> tags = new HashMap<>();
            tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_STAGE, SolaceJmsObservabilityConstants.STAGE_SETTLED);
            tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME, outcome);
            if (failed) {
                tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME_REASON,
                        SolaceJmsObservabilityConstants.REASON_COMMIT_FAILED);
            }
            tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(work.operations()));
            span.addTags(tags);
            linksOf(work, false, parentContextOf(context)).forEach(link -> link.addTo(span));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace JMS transaction", t);
        }
    }

    /**
     * The links of a settlement, at most {@link SolaceJmsObservabilityConstants#MAX_SPAN_LINKS}.
     *
     * @param toPublish whether to link to the spans that published the messages too
     */
    static List<SolaceJmsSpanLink> linksOf(SolaceJmsPendingWork work, boolean toPublish,
                                           Map<String, String> parentContext) {
        List<SolaceJmsSpanLink> links = new ArrayList<>();
        for (SolaceJmsPendingWork.SpanSource source : work.spanSources()) {
            List<Map<String, String>> contexts = toPublish
                    ? List.of(source.publishContext(), traceContextOf(source.handedOutBy()))
                    : List.of(traceContextOf(source.handedOutBy()));
            for (Map<String, String> context : contexts) {
                if (links.size() < SolaceJmsObservabilityConstants.MAX_SPAN_LINKS && !context.isEmpty()
                        && !SolaceJmsSpanLink.sameSpan(context, parentContext)) {
                    links.add(new SolaceJmsSpanLink(context, source.attributes()));
                }
            }
        }
        return links;
    }

    static Map<String, String> standardSpanTags(SolaceJmsEventObserver observer) {
        Map<String, String> tags = new HashMap<>();
        tags.put(SolaceJmsObservabilityConstants.TAG_SERVER_ADDRESS, observer.getServerAddress());
        tags.put(SolaceJmsObservabilityConstants.TAG_SERVER_PORT, observer.getServerPort());
        if (!NONE.equals(observer.getDestinationName())) {
            tags.put(SolaceJmsObservabilityConstants.TAG_DESTINATION_NAME, observer.getDestinationName());
            tags.put(SolaceJmsObservabilityConstants.TAG_DESTINATION_KIND, observer.getDestinationKind());
        }
        if (!NONE.equals(observer.getConsumerGroup())) {
            tags.put(SolaceJmsObservabilityConstants.TAG_CONSUMER_GROUP, observer.getConsumerGroup());
        }
        tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_TYPE, SolaceJmsObservabilityConstants.EVENT_TYPE_MESSAGE);
        return tags;
    }

    static Map<String, String> messageTags(Message message, long size) throws JMSException {
        Map<String, String> tags = identityTags(message);
        tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_SIZE, String.valueOf(size));
        putIfPresent(tags, SolaceJmsObservabilityConstants.TAG_EVENT_CORRELATION_ID, message.getJMSCorrelationID());
        long timestamp = message.getJMSTimestamp();
        if (timestamp > 0) {
            tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_CREATED, String.valueOf(timestamp));
        }
        return tags;
    }

    static Map<String, String> deliveryTags(SolaceJmsEventObserver observer, Message message) throws JMSException {
        Map<String, String> tags = messageTags(message, SolaceJmsEventObserver.payloadSize(message));
        // A subscription can have wildcards; the message names the topic it was published to
        if (SolaceJmsObservabilityConstants.DESTINATION_KIND_TOPIC.equals(observer.getDestinationKind())
                && message.getJMSDestination() instanceof Topic topic) {
            putIfPresent(tags, SolaceJmsObservabilityConstants.TAG_DESTINATION_NAME, topic.getTopicName());
        }
        if (message instanceof SolMessage solMessage) {
            // Solace counts the first delivery; it is absent when the broker does not track deliveries
            Integer deliveryCount = solMessage.getJMSXDeliveryCount();
            if (deliveryCount != null && deliveryCount > 0) {
                tags.put(SolaceJmsObservabilityConstants.TAG_EVENT_REDELIVERY_COUNT,
                        String.valueOf(deliveryCount - 1));
            }
        }
        return tags;
    }

    // The message id and its position: the replication group message id the broker assigned
    static Map<String, String> identityTags(Message message) {
        Map<String, String> tags = new HashMap<>();
        try {
            putIfPresent(tags, SolaceJmsObservabilityConstants.TAG_EVENT_ID, message.getJMSMessageID());
            if (message instanceof SolMessage solMessage && solMessage.getMessage() != null) {
                ReplicationGroupMessageId position = solMessage.getMessage().getReplicationGroupMessageId();
                putIfPresent(tags, SolaceJmsObservabilityConstants.TAG_EVENT_POSITION,
                        position == null ? null : position.toString());
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to read the identity of a Solace JMS message", t);
        }
        return tags;
    }

    /**
     * Returns the W3C trace context a message carries, or an empty map when it has no {@code traceparent}.
     */
    static Map<String, String> traceHeadersOf(Message message) throws JMSException {
        Map<String, String> traceContext = new HashMap<>();
        if (!message.propertyExists(TRACEPARENT)) {
            return traceContext;
        }
        for (String key : TRACE_HEADERS) {
            Object value = message.propertyExists(key) ? message.getObjectProperty(key) : null;
            if (value != null) {
                traceContext.put(key, value.toString());
            }
        }
        return traceContext;
    }

    private static void putIfPresent(Map<String, String> tags, String key, String value) {
        if (value != null && !value.isEmpty()) {
            tags.put(key, value);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> traceContextOf(Object handedOutBy) {
        if (handedOutBy instanceof ObserverContext handlerContext) {
            BSpan span = handlerContext.getSpan();
            return span == null ? Map.of() : span.extractContextAsHttpHeaders();
        }
        return (Map<String, String>) handedOutBy;
    }

    private static Map<String, String> parentContextOf(ObserverContext context) {
        BSpan parent = spanOf(context.getParent());
        return parent == null ? Map.of() : parent.extractContextAsHttpHeaders();
    }

    // Null when tracing is off or the call is not observed. A new context is never created: one without a span
    // becomes the parent of the next observed call on the strand, which then fails to start.
    private static BSpan spanOf(ObserverContext context) {
        return context == null || !ObserveUtils.isTracingEnabled() ? null : context.getSpan();
    }
}
