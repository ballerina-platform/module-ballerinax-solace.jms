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

import com.solacesystems.jcsmp.JCSMPFlowTransportException;
import com.solacesystems.jcsmp.JCSMPTransportException;
import com.solacesystems.jcsmp.StaleSessionException;
import com.solacesystems.jcsmp.transaction.TransactionResultUnknownException;
import com.solacesystems.jms.SolConnection;
import com.solacesystems.jms.events.SolConnectionEvent;
import com.solacesystems.jms.events.SolReconnectedEvent;
import com.solacesystems.jms.events.SolReconnectingEvent;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BArray;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;

import java.nio.charset.StandardCharsets;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.logging.Logger;

import javax.jms.BytesMessage;
import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.MapMessage;
import javax.jms.Message;
import javax.jms.Session;
import javax.jms.TextMessage;

import static io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants.NONE;

/**
 * Records the {@code event_*} metrics of one producer, consumer, listener or listener service, each of which owns at
 * most one JMS session. It is kept in the Ballerina object's native data; {@link #of(BObject)} returns an observer
 * that records nothing when there is none. No method throws, so observability never affects messaging.
 */
public final class SolaceJmsEventObserver {

    private static final Logger LOGGER = Logger.getLogger(SolaceJmsEventObserver.class.getName());

    private static final String NATIVE_DATA_KEY = "SolaceJmsEventObserver";
    private static final String TEMPORARY_QUEUE_PREFIX = "#P2P/QTMP";
    private static final String P2P_PREFIX = "#P2P/";
    private static final int MAX_CAUSE_DEPTH = 10;
    private static final SolaceJmsEventObserver DISABLED = new SolaceJmsEventObserver(false,
            SolaceJmsObservabilityConstants.TYPE_CLIENT, new String[]{NONE, NONE}, null, null, null,
            Settlement.NONE, null);

    /**
     * Who settles a received message, which decides whether it is in flight and when it counts as settled.
     */
    public enum Settlement {
        /** Direct messages, or a session that only sends: the broker keeps no state, so nothing is settled. */
        NONE,
        /** The JMS provider acknowledges each message as a receive call returns it. */
        ON_DELIVERY,
        /** The JMS provider acknowledges each message when the listener returns, whatever the handler did. */
        ON_RETURN,
        /** The application acknowledges, which settles every message its session has received. */
        EXPLICIT,
        /** A commit or rollback of the session settles every message received in it. */
        TRANSACTED
    }

    private enum LinkState { NEW, UP, DOWN, CLOSED }

    private final boolean enabled;
    private final String type;
    private final String serverAddress;
    private final String serverPort;
    private final String destinationKind;
    private final String consumerGroup;
    private final Settlement settlement;
    // The observer that keeps the link state of the connection: itself, or the listener's for an attached service
    private final SolaceJmsEventObserver linkOwner;
    // The services of a listener, whose sessions share its connection
    private final List<SolaceJmsEventObserver> services = new CopyOnWriteArrayList<>();

    // Set again when the broker names a temporary queue
    private volatile String destinationName;

    // Guarded by this
    private LinkState linkState = LinkState.NEW;

    // Guards pending and closed, so a message received while the client closes is either released or not tracked
    private final Object pendingLock = new Object();
    private SolaceJmsPendingWork pending = new SolaceJmsPendingWork();
    // Counts the connection losses, so work taken out before a loss is not put back after it
    private long connectionGeneration = 0;
    private boolean closed = false;

    private SolaceJmsEventObserver(boolean enabled, String type, String[] server, String destinationName,
                                   String destinationKind, String consumerGroup, Settlement settlement,
                                   SolaceJmsEventObserver linkOwner) {
        this.enabled = enabled;
        this.type = type;
        this.serverAddress = server[0];
        this.serverPort = server[1];
        this.destinationName = isBlank(destinationName) ? NONE : destinationName;
        this.destinationKind = isBlank(destinationKind) ? NONE : destinationKind;
        this.consumerGroup = isBlank(consumerGroup) ? NONE : consumerGroup;
        this.settlement = settlement;
        this.linkOwner = linkOwner == null ? this : linkOwner;
    }

    /**
     * Creates the observer of a producer or consumer.
     *
     * @param destinationName the default destination of a producer or the destination of a consumer, may be
     *                        {@code null}
     */
    public static SolaceJmsEventObserver forClient(String url, String destinationName, String destinationKind,
                                                   String consumerGroup, Settlement settlement) {
        return new SolaceJmsEventObserver(isObserved(), SolaceJmsObservabilityConstants.TYPE_CLIENT,
                parseServer(url), destinationName, destinationKind, consumerGroup, settlement, null);
    }

    /**
     * Creates the observer of a listener, which owns the connection its services share.
     */
    public static SolaceJmsEventObserver forListener(String url) {
        return new SolaceJmsEventObserver(isObserved(), SolaceJmsObservabilityConstants.TYPE_LISTENER,
                parseServer(url), null, null, null, Settlement.NONE, null);
    }

    /**
     * Creates the observer of a service attached to this listener. Its link is the listener's connection.
     */
    public SolaceJmsEventObserver forService(String destinationName, String destinationKind, String consumerGroup,
                                             Settlement settlement) {
        SolaceJmsEventObserver service = new SolaceJmsEventObserver(enabled, type,
                new String[]{serverAddress, serverPort}, destinationName, destinationKind, consumerGroup, settlement,
                this);
        // Only an enabled listener closes its services, so only those are kept
        if (enabled) {
            services.add(service);
        }
        return service;
    }

    /**
     * Returns how the messages of a session are settled.
     *
     * @param jmsAckMode  the acknowledgement mode of the JMS session
     * @param direct      whether messages are delivered with no broker state: a non-durable topic subscription over
     *                    direct transport
     * @param providerAck when the JMS provider acknowledges a message in the automatic modes
     */
    public static Settlement settlementOf(int jmsAckMode, boolean direct, Settlement providerAck) {
        if (direct) {
            return Settlement.NONE;
        }
        return switch (jmsAckMode) {
            case Session.SESSION_TRANSACTED -> Settlement.TRANSACTED;
            case Session.CLIENT_ACKNOWLEDGE -> Settlement.EXPLICIT;
            default -> providerAck;
        };
    }

    private static boolean isObserved() {
        return SolaceJmsMetricsUtil.metricsEnabled() || ObserveUtils.isTracingEnabled();
    }

    /**
     * Attaches this observer to the Ballerina object that owns the connection and registers its link at 0, so a
     * liveness check reads 0 instead of no data.
     */
    public void attach(BObject object) {
        if (enabled) {
            SolaceJmsMetricsUtil.reportLinksActive(context(), 0);
        }
        object.addNativeData(NATIVE_DATA_KEY, this);
    }

    /**
     * Attaches this observer to another Ballerina object, such as the Caller of a service, also when it is disabled.
     */
    public void shareWith(BObject object) {
        object.addNativeData(NATIVE_DATA_KEY, this);
    }

    /**
     * Attaches this observer to a message record, so an acknowledgement settles the session the message came from.
     */
    public void shareWith(BMap<?, ?> message) {
        message.addNativeData(NATIVE_DATA_KEY, this);
    }

    /**
     * Returns the observer attached to a Ballerina object, or one that records nothing.
     */
    public static SolaceJmsEventObserver of(BObject object) {
        return object.getNativeData(NATIVE_DATA_KEY) instanceof SolaceJmsEventObserver observer ? observer : DISABLED;
    }

    /**
     * Returns the observer of the session a message was received in, or one that records nothing.
     */
    public static SolaceJmsEventObserver of(BMap<?, ?> message) {
        return message.getNativeData(NATIVE_DATA_KEY) instanceof SolaceJmsEventObserver observer
                ? observer : DISABLED;
    }

    /**
     * Follows a connection the broker has accepted: its link is up, and moves with the connection's events.
     */
    public void watch(Connection connection) {
        if (!enabled) {
            return;
        }
        linkState(true);
        try {
            connection.setExceptionListener(this::onException);
            if (connection instanceof SolConnection solConnection) {
                solConnection.setConnectionEventListener(this::onEvent);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to follow the events of a Solace JMS connection", t);
        }
    }

    void onEvent(SolConnectionEvent event) {
        if (event instanceof SolReconnectingEvent) {
            connectionLost();
        } else if (event instanceof SolReconnectedEvent) {
            linkState(true);
        }
    }

    void onException(JMSException exception) {
        // The provider reports a connection it gave up on as a plain JMSException with a message only
        boolean gaveUp = exception.getClass() == JMSException.class && exception.getErrorCode() == null
                && exception.getLinkedException() == null;
        if (gaveUp || isBrokerUnreachable(exception)) {
            connectionLost();
        }
    }

    /**
     * Records the connection being lost. The broker delivers unsettled messages again, as new deliveries, and rolls
     * open transactions back.
     */
    private void connectionLost() {
        linkState(false);
        releasePending();
        services.forEach(SolaceJmsEventObserver::releasePending);
    }

    private void releasePending() {
        SolaceJmsPendingWork lost;
        synchronized (pendingLock) {
            connectionGeneration++;
            lost = takePending();
        }
        release(lost, NONE);
    }

    private SolaceJmsPendingWork takePending() {
        synchronized (pendingLock) {
            SolaceJmsPendingWork taken = pending;
            taken.takenInGeneration(connectionGeneration);
            pending = new SolaceJmsPendingWork();
            return taken;
        }
    }

    /**
     * Sets the name the broker gave the destination, such as a temporary queue's.
     */
    public void destinationResolved(String name) {
        if (!isBlank(name)) {
            destinationName = name;
        }
    }

    boolean isEnabled() {
        return enabled;
    }

    String getType() {
        return type;
    }

    String getServerAddress() {
        return serverAddress;
    }

    String getServerPort() {
        return serverPort;
    }

    public String getDestinationName() {
        return destinationName;
    }

    public String getDestinationKind() {
        return destinationKind;
    }

    String getConsumerGroup() {
        return consumerGroup;
    }

    private String handlerName() {
        return SolaceJmsObservabilityConstants.TYPE_LISTENER.equals(type)
                ? SolaceJmsObservabilityConstants.HANDLER_ON_MESSAGE : NONE;
    }

    /**
     * Records one message sent, or not sent, to a destination. One sent in a transaction is published only when the
     * transaction commits, so it is counted then.
     *
     * @param bytes the payload size, see {@link #payloadSize(Message, Object)}
     */
    public void published(String destination, String kind, boolean success, long bytes) {
        if (!enabled) {
            return;
        }
        try {
            String template = destinationTemplate(destination);
            String destinationKind = isBlank(kind) ? NONE : kind;
            if (success && settlement == Settlement.TRANSACTED) {
                synchronized (pendingLock) {
                    if (!closed) {
                        pending.addPublished(template, destinationKind, bytes);
                    }
                }
                return;
            }
            reportPublished(new SolaceJmsPendingWork.Published(template, destinationKind, 1, bytes), success);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a published Solace JMS message", t);
        }
    }

    private void reportPublished(SolaceJmsPendingWork.Published published, boolean success) {
        try {
            SolaceJmsMetricsUtil.reportEventStage(eventContext(published.template(), published.kind(), NONE),
                    SolaceJmsObservabilityConstants.STAGE_PUBLISHED,
                    success ? SolaceJmsObservabilityConstants.OUTCOME_SUCCESS
                            : SolaceJmsObservabilityConstants.OUTCOME_FAILURE, NONE, NONE, published.count());
            if (success) {
                SolaceJmsMetricsUtil.reportBytesTransferred(new SolaceJmsEventObserverContext(type, serverAddress,
                        serverPort, published.template(), published.kind()),
                        SolaceJmsObservabilityConstants.DIRECTION_OUTBOUND, published.bytes());
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report a published Solace JMS message", t);
        }
    }

    /**
     * Records one message arriving. It stays in flight until it is settled, unless the provider acknowledges it on
     * delivery or the broker keeps no state for it.
     *
     * @return the work the message was added to, to pass with its span to {@link SolaceJmsTracingUtil}, or {@code null}
     * when nothing will settle it
     */
    public SolaceJmsPendingWork received(Message message) {
        if (!enabled) {
            return null;
        }
        try {
            linkState(true);
            reportStage(SolaceJmsObservabilityConstants.STAGE_RECEIVED,
                    SolaceJmsObservabilityConstants.OUTCOME_SUCCESS, NONE, NONE, 1);
            SolaceJmsMetricsUtil.reportBytesTransferred(destinationContext(),
                    SolaceJmsObservabilityConstants.DIRECTION_INBOUND, payloadSize(message));
            switch (settlement) {
                case ON_DELIVERY -> reportStage(SolaceJmsObservabilityConstants.STAGE_SETTLED,
                        SolaceJmsObservabilityConstants.OUTCOME_ACCEPTED, NONE, handlerName(), 1);
                case ON_RETURN, EXPLICIT, TRANSACTED -> {
                    return track();
                }
                default -> {
                    // Direct messages are never settled
                }
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a received Solace JMS message", t);
        }
        return null;
    }

    private SolaceJmsPendingWork track() {
        SolaceJmsPendingWork work;
        synchronized (pendingLock) {
            if (closed) {
                return null;
            }
            work = pending;
            work.addReceived();
        }
        reportInflight(1);
        return work;
    }

    /**
     * Records a message the connector took from the broker and did not give to the application.
     */
    public void skipped(String reason) {
        if (!enabled) {
            return;
        }
        try {
            reportStage(SolaceJmsObservabilityConstants.STAGE_RECEIVED,
                    SolaceJmsObservabilityConstants.OUTCOME_SKIPPED, reason, NONE, 1);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a skipped Solace JMS message", t);
        }
    }

    /**
     * Records the time taken to bind a received payload to the type the application asked for.
     */
    public void bound(long startNanos, Throwable error) {
        if (!enabled) {
            return;
        }
        try {
            SolaceJmsMetricsUtil.reportDatabindingDuration(destinationContext(), handlerName(), errorType(error),
                    (System.nanoTime() - startNanos) / 1_000_000_000.0);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS data binding", t);
        }
    }

    /**
     * Keeps the span that handled a received message, for the settlement or commit that covers it to link to.
     *
     * @param work what {@link #received} returned. When the message is no longer pending, such as after a connection
     *             loss, the span is dropped: what settles next does not cover it
     */
    void addSpanSource(SolaceJmsPendingWork work, SolaceJmsPendingWork.SpanSource source) {
        synchronized (pendingLock) {
            if (work == pending) {
                addSpanSource(source);
            }
        }
    }

    /**
     * Keeps the span of a send, for the commit that covers it to link to.
     */
    void addSpanSource(SolaceJmsPendingWork.SpanSource source) {
        if (settlement != Settlement.EXPLICIT && settlement != Settlement.TRANSACTED) {
            return;
        }
        synchronized (pendingLock) {
            if (!closed) {
                pending.addSpanSource(source);
            }
        }
    }

    /**
     * Records a listener returning from a message. In the automatic modes the JMS provider then acknowledges it,
     * also when the handler failed.
     */
    public void listenerReturned() {
        try {
            listenerReturned0();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
        }
    }

    private void listenerReturned0() {
        if (!enabled || settlement != Settlement.ON_RETURN) {
            return;
        }
        settle(takePending(), SolaceJmsObservabilityConstants.OUTCOME_ACCEPTED, NONE);
    }

    /**
     * Takes what an acknowledgement is about to settle. A close that happens meanwhile does not release it: the call
     * reports its own outcome.
     *
     * @return the work to pass to {@link #acknowledged}, or {@code null} when this session does not settle that way
     */
    public SolaceJmsPendingWork beginAcknowledge() {
        try {
            return beginAcknowledge0();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
            return null;
        }
    }

    private SolaceJmsPendingWork beginAcknowledge0() {
        return enabled && settlement == Settlement.EXPLICIT ? takePending() : null;
    }

    /**
     * Records the result of an acknowledgement. When it failed the broker delivers the messages again.
     *
     * @return the outcome recorded, or {@code null} when it settled nothing
     */
    public String acknowledged(SolaceJmsPendingWork work, Throwable error) {
        try {
            return acknowledged0(work, error);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
            return null;
        }
    }

    private String acknowledged0(SolaceJmsPendingWork work, Throwable error) {
        if (work == null) {
            return null;
        }
        failed(error);
        if (work.received() == 0) {
            return null;
        }
        if (error == null) {
            settle(work, SolaceJmsObservabilityConstants.OUTCOME_ACCEPTED, NONE);
            return SolaceJmsObservabilityConstants.OUTCOME_ACCEPTED;
        }
        release(work, SolaceJmsObservabilityConstants.REASON_ACK_FAILED);
        return SolaceJmsObservabilityConstants.OUTCOME_RELEASED;
    }

    /**
     * Takes what a commit or rollback is about to end.
     *
     * @return the work to pass to {@link #committed} or {@link #rolledBack}, or {@code null} when the session is not
     * transacted or is closed
     */
    public SolaceJmsPendingWork beginTransactionEnd() {
        try {
            return beginTransactionEnd0();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
            return null;
        }
    }

    private SolaceJmsPendingWork beginTransactionEnd0() {
        if (!enabled || settlement != Settlement.TRANSACTED) {
            return null;
        }
        synchronized (pendingLock) {
            return closed ? null : takePending();
        }
    }

    /**
     * Records the result of a commit. A failed commit rolls the transaction back, unless the Solace API reports that
     * it does not know what the broker did.
     *
     * @return the outcome for the span, or {@code null} when no transaction ended
     */
    public String committed(SolaceJmsPendingWork work, Throwable error) {
        try {
            return committed0(work, error);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
            return null;
        }
    }

    private String committed0(SolaceJmsPendingWork work, Throwable error) {
        if (work == null) {
            return null;
        }
        if (error == null) {
            linkState(true);
            work.publishes().forEach(published -> reportPublished(published, true));
            settle(work, SolaceJmsObservabilityConstants.OUTCOME_ACCEPTED, NONE);
            return SolaceJmsObservabilityConstants.OUTCOME_COMMITTED;
        }
        failed(error);
        if (hasCause(error, TransactionResultUnknownException.class)) {
            reportInflight(-work.received());
            return SolaceJmsObservabilityConstants.OUTCOME_UNKNOWN;
        }
        work.publishes().forEach(published -> reportPublished(published, false));
        release(work, SolaceJmsObservabilityConstants.REASON_COMMIT_FAILED);
        return SolaceJmsObservabilityConstants.OUTCOME_ROLLED_BACK;
    }

    /**
     * Records the result of a rollback. The broker delivers the received messages again; the sent ones were never
     * published. When the rollback failed the transaction is still open.
     *
     * @return the outcome for the span, or {@code null} when no transaction ended
     */
    public String rolledBack(SolaceJmsPendingWork work, Throwable error) {
        try {
            return rolledBack0(work, error);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
            return null;
        }
    }

    private String rolledBack0(SolaceJmsPendingWork work, Throwable error) {
        if (work == null) {
            return null;
        }
        if (error == null) {
            linkState(true);
            release(work, NONE);
            return SolaceJmsObservabilityConstants.OUTCOME_ROLLED_BACK;
        }
        failed(error);
        boolean restored = false;
        synchronized (pendingLock) {
            // After a close or a connection loss the broker no longer holds the transaction open
            if (!closed && work.generation() == connectionGeneration) {
                work.mergeInto(pending);
                restored = true;
            }
        }
        if (!restored) {
            release(work, NONE);
        }
        return null;
    }

    private void release(SolaceJmsPendingWork work, String reason) {
        settle(work, SolaceJmsObservabilityConstants.OUTCOME_RELEASED, reason);
    }

    private void settle(SolaceJmsPendingWork work, String outcome, String reason) {
        try {
            reportStage(SolaceJmsObservabilityConstants.STAGE_SETTLED, outcome, reason, handlerName(),
                    work.received());
            reportInflight(-work.received());
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS settlement", t);
        }
    }

    /**
     * Records the client, listener or service being closed. Unsettled messages go back to the broker, and the
     * connection of a client or listener is no longer a link. Closing again records nothing.
     */
    public void closed() {
        try {
            closed0();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
        }
    }

    private void closed0() {
        if (!enabled) {
            return;
        }
        services.forEach(SolaceJmsEventObserver::closed0);
        SolaceJmsPendingWork unsettled;
        synchronized (pendingLock) {
            closed = true;
            unsettled = takePending();
        }
        release(unsettled, NONE);
        if (linkOwner == this) {
            linkClosed();
        } else {
            linkOwner.services.remove(this);
        }
    }

    int serviceCount() {
        return services.size();
    }

    long inflight() {
        synchronized (pendingLock) {
            return pending.received();
        }
    }

    /**
     * Moves the link of the connection up or down. A service moves its listener's link.
     */
    void linkState(boolean up) {
        try {
            linkState0(up);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
        }
    }

    private void linkState0(boolean up) {
        if (linkOwner != this) {
            linkOwner.linkState0(up);
            return;
        }
        synchronized (this) {
            if (!enabled || linkState == LinkState.CLOSED) {
                return;
            }
            if (up && linkState != LinkState.UP) {
                linkState = LinkState.UP;
                SolaceJmsMetricsUtil.reportLinksActive(context(), 1);
            } else if (!up && linkState == LinkState.UP) {
                linkState = LinkState.DOWN;
                SolaceJmsMetricsUtil.reportLinksActive(context(), -1);
            }
        }
    }

    private synchronized void linkClosed() {
        if (linkState == LinkState.UP) {
            SolaceJmsMetricsUtil.reportLinksActive(context(), -1);
        }
        linkState = LinkState.CLOSED;
    }

    /**
     * Records an operation that reached the broker, such as a send. An acknowledgement does not count: the Solace API
     * only queues it locally.
     */
    public void reachedBroker() {
        linkState(true);
    }

    /**
     * Judges the link from a failed operation: it is down only when the failure says the broker is unreachable.
     */
    public void failed(Throwable error) {
        try {
            failed0(error);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record a Solace JMS observability event", t);
        }
    }

    private void failed0(Throwable error) {
        if (enabled && error != null && isBrokerUnreachable(error)) {
            linkState(false);
        }
    }

    private void reportStage(String stage, String outcome, String reason, String handlerName, long count) {
        SolaceJmsMetricsUtil.reportEventStage(eventContext(destinationTemplate(destinationName), destinationKind,
                consumerGroup), stage, outcome, reason, handlerName, count);
    }

    // A delta, not a value: several clients on one destination share the series
    private void reportInflight(long delta) {
        SolaceJmsMetricsUtil.reportInProgress(eventContext(destinationTemplate(destinationName), destinationKind,
                consumerGroup), SolaceJmsObservabilityConstants.INPROGRESS_INFLIGHT, delta);
    }

    private SolaceJmsEventObserverContext context() {
        return new SolaceJmsEventObserverContext(type, serverAddress, serverPort);
    }

    private SolaceJmsEventObserverContext destinationContext() {
        return new SolaceJmsEventObserverContext(type, serverAddress, serverPort,
                destinationTemplate(destinationName), destinationKind);
    }

    private SolaceJmsEventObserverContext eventContext(String template, String kind, String group) {
        SolaceJmsEventObserverContext context = new SolaceJmsEventObserverContext(type, serverAddress, serverPort,
                template, kind);
        context.addTag(SolaceJmsObservabilityConstants.TAG_CONSUMER_GROUP, group);
        // Solace has no partitions a client can see; partitioned queues are internal to the broker
        context.addTag(SolaceJmsObservabilityConstants.TAG_DESTINATION_PARTITION, NONE);
        return context;
    }

    /**
     * Adds the standard tags to the runtime's observer context of a handler run or client call, so the runtime's own
     * metrics can be filtered like the {@code event_*} metrics.
     *
     * @param destination the destination of this call, or {@code null} for the observer's own
     */
    void tagRuntimeContext(ObserverContext context, String destination) {
        if (!enabled || context == null) {
            return;
        }
        context.addTag(SolaceJmsObservabilityConstants.TAG_MODULE, SolaceJmsObservabilityConstants.MODULE_SOLACE_JMS);
        context.addTag(SolaceJmsObservabilityConstants.TAG_PROTOCOL, SolaceJmsObservabilityConstants.PROTOCOL_SMF);
        context.addTag(SolaceJmsObservabilityConstants.TAG_TYPE, type);
        context.addTag(SolaceJmsObservabilityConstants.TAG_DESTINATION_TEMPLATE,
                destinationTemplate(destination == null ? destinationName : destination));
        String host = SolaceJmsMetricsUtil.getHost();
        if (host != null) {
            context.addTag(SolaceJmsObservabilityConstants.TAG_HOST, host);
        }
    }

    /**
     * Tags the observer context of the client call running now and returns it, or {@code null} when the call is not
     * observed. A context is never created here.
     */
    ObserverContext tagRuntimeCall(Environment env, String destination) {
        if (!enabled) {
            return null;
        }
        try {
            ObserverContext context = ObserveUtils.getObserverContextOfCurrentFrame(env);
            tagRuntimeContext(context, destination);
            return context;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag a Solace JMS call", t);
            return null;
        }
    }

    /**
     * The payload size of a message about to be sent. The body of a bytes message cannot be measured while it is
     * written, so its size is taken from the Ballerina payload.
     */
    public long payloadSize(Message message, Object payload) {
        if (!enabled) {
            return 0;
        }
        return message instanceof BytesMessage && payload instanceof BArray bytes ? bytes.size()
                : payloadSize(message);
    }

    /**
     * The payload size of a message, the same on both sides of the broker: the UTF-8 bytes of a text, the length of a
     * byte array, and the keys and values of a map.
     */
    static long payloadSize(Message message) {
        try {
            return switch (message) {
                case TextMessage text -> utf8Length(text.getText());
                case BytesMessage bytes -> bytes.getBodyLength();
                case MapMessage map -> {
                    long size = 0;
                    Enumeration<?> names = map.getMapNames();
                    while (names.hasMoreElements()) {
                        String name = String.valueOf(names.nextElement());
                        size += utf8Length(name) + valueSize(map.getObject(name));
                    }
                    yield size;
                }
                case null, default -> 0;
            };
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to measure a Solace JMS message", t);
            return 0;
        }
    }

    private static long valueSize(Object value) {
        return switch (value) {
            case null -> 0;
            case byte[] bytes -> bytes.length;
            case Boolean ignored -> 1;
            case Byte ignored -> Byte.BYTES;
            case Short ignored -> Short.BYTES;
            case Integer ignored -> Integer.BYTES;
            case Float ignored -> Float.BYTES;
            case Long ignored -> Long.BYTES;
            case Double ignored -> Double.BYTES;
            default -> utf8Length(value.toString());
        };
    }

    private static long utf8Length(String text) {
        return text == null ? 0 : text.getBytes(StandardCharsets.UTF_8).length;
    }

    static String errorType(Throwable error) {
        if (error == null) {
            return NONE;
        }
        String name = error instanceof BError bError ? TypeUtils.getType(bError).getName()
                : error.getClass().getSimpleName();
        return isBlank(name) ? SolaceJmsObservabilityConstants.OTHER_ERROR : name;
    }

    /**
     * Whether a failure says the connection cannot reach the broker: a transport failure or a stale session anywhere
     * in the cause chain. A flow's own transport failure unbinds one flow, not the connection, and an error answer
     * from the broker proves it was reachable.
     */
    static boolean isBrokerUnreachable(Throwable error) {
        return !hasCause(error, JCSMPFlowTransportException.class)
                && (hasCause(error, JCSMPTransportException.class) || hasCause(error, StaleSessionException.class));
    }

    // JMS exceptions carry the provider's exception as a linked exception, which need not be the cause
    private static boolean hasCause(Throwable error, Class<? extends Throwable> causeType) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (causeType.isInstance(current)) {
                return true;
            }
            Throwable linked = current instanceof JMSException jmsException ? jmsException.getLinkedException() : null;
            current = linked != null ? linked : current.getCause();
        }
        return false;
    }

    /**
     * The low-cardinality name of a destination: temporary queues and other broker-generated {@code #P2P} names are
     * templated, and an unnamed destination is {@code none}.
     */
    static String destinationTemplate(String destinationName) {
        if (isBlank(destinationName)) {
            return NONE;
        }
        if (destinationName.startsWith(TEMPORARY_QUEUE_PREFIX)) {
            return TEMPORARY_QUEUE_PREFIX + "/*";
        }
        if (destinationName.startsWith(P2P_PREFIX)) {
            return P2P_PREFIX + "*";
        }
        return destinationName;
    }

    /**
     * Returns the lower-cased host and the port of the first broker in a host list such as
     * {@code smfs://user@broker:55443,smf://backup}. The scheme gives the default port; credentials are dropped.
     */
    static String[] parseServer(String url) {
        if (isBlank(url)) {
            return new String[]{NONE, NONE};
        }
        String host = url.split(",", 2)[0].trim();
        String port = SolaceJmsObservabilityConstants.PORT_SMF;
        int scheme = host.indexOf("://");
        if (scheme >= 0) {
            port = defaultPort(host.substring(0, scheme).toLowerCase(Locale.ROOT));
            host = host.substring(scheme + 3);
        }
        int slash = host.indexOf('/');
        if (slash >= 0) {
            host = host.substring(0, slash);
        }
        host = host.substring(host.lastIndexOf('@') + 1);
        int portSeparator = host.lastIndexOf(':');
        if (host.startsWith("[")) {
            int bracket = host.indexOf(']');
            if (bracket > 0) {
                if (portSeparator > bracket && portSeparator < host.length() - 1) {
                    port = host.substring(portSeparator + 1);
                }
                host = host.substring(1, bracket);
            }
        } else if (portSeparator >= 0 && host.indexOf(':') == portSeparator) {
            if (portSeparator < host.length() - 1) {
                port = host.substring(portSeparator + 1);
            }
            host = host.substring(0, portSeparator);
        }
        return host.isEmpty() ? new String[]{NONE, NONE} : new String[]{host.toLowerCase(Locale.ROOT), port};
    }

    private static String defaultPort(String scheme) {
        return switch (scheme) {
            case "smfs", "tcps" -> SolaceJmsObservabilityConstants.PORT_SMF_TLS;
            case "ws", "http" -> SolaceJmsObservabilityConstants.PORT_HTTP;
            case "wss", "https" -> SolaceJmsObservabilityConstants.PORT_HTTPS;
            default -> SolaceJmsObservabilityConstants.PORT_SMF;
        };
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
