/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.org).
 *
 *  WSO2 LLC. licenses this file to you under the Apache License,
 *  Version 2.0 (the "License"); you may not use this file except
 *  in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied. See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package io.ballerina.lib.solace.jms.producer;

import com.solacesystems.jms.SolConnectionFactory;
import com.solacesystems.jms.SolJmsUtility;
import io.ballerina.lib.solace.jms.CommonUtils;
import io.ballerina.lib.solace.jms.config.ConnectionConfiguration;
import io.ballerina.lib.solace.jms.observability.SolaceJmsEventObserver;
import io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants;
import io.ballerina.lib.solace.jms.observability.SolaceJmsPendingWork;
import io.ballerina.lib.solace.jms.observability.SolaceJmsTracingUtil;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObserverContext;

import java.util.Hashtable;
import java.util.concurrent.CompletableFuture;

import javax.jms.Connection;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageProducer;
import javax.jms.Session;

/**
 * Actions class for {@link javax.jms.MessageProducer} with utility methods to invoke as inter-op functions.
 */
public final class Actions {

    private static final String NATIVE_PRODUCER = "native.producer";
    private static final String NATIVE_SESSION = "native.session";
    private static final String NATIVE_CONNECTION = "native.connection";
    private static final BString PAYLOAD = StringUtils.fromString("payload");
    private static final BString TOPIC_NAME = StringUtils.fromString("topicName");
    private static final BString QUEUE_NAME = StringUtils.fromString("queueName");

    private Actions() {}

    /**
     * Creates a {@link javax.jms.MessageProducer} using the broker URL and producer configurations.
     *
     * @param producer Ballerina producer object
     * @param url      Solace broker URL
     * @param config   Ballerina producer configurations
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object init(BObject producer, BString url, BMap<BString, Object> config) {
        Connection connection = null;
        Session session = null;
        try {
            ProducerConfiguration producerConfig = new ProducerConfiguration(config);
            SolaceJmsEventObserver observer = attachObserver(producer, url.getValue(), producerConfig);
            ConnectionConfiguration connConfig = producerConfig.connectionConfig();
            Hashtable<String, Object> connectionProps = CommonUtils.buildConnectionProperties(
                    url.getValue(), connConfig);
            SolConnectionFactory connectionFactory = SolJmsUtility.createConnectionFactory(connectionProps);

            // Configure transport mode from connection configuration
            connectionFactory.setDirectTransport(connConfig.directTransport());
            connectionFactory.setDirectOptimized(connConfig.directOptimized());
            CommonUtils.applyConnectionFactorySettings(connectionFactory, connConfig);

            connection = connectionFactory.createConnection();
            observer.watch(connection);
            connection.start();

            session = connection.createSession(producerConfig.transacted(), Session.AUTO_ACKNOWLEDGE);
            Destination destination = producerConfig.destination() != null ?
                    createDestination(session, producerConfig.destination()) : null;
            MessageProducer jmsProducer = session.createProducer(destination);

            producer.addNativeData(NATIVE_PRODUCER, jmsProducer);
            producer.addNativeData(NATIVE_SESSION, session);
            producer.addNativeData(NATIVE_CONNECTION, connection);

            return null;
        } catch (JMSException exception) {
            SolaceJmsEventObserver.of(producer).closed();
            closeQuietly(session, connection);
            return CommonUtils.createError(
                    String.format("Error occurred while initializing the Solace MessageProducer: %s",
                            exception.getMessage()), exception);
        } catch (Exception exception) {
            SolaceJmsEventObserver.of(producer).closed();
            closeQuietly(session, connection);
            return CommonUtils.createError(
                    String.format("Unexpected error occurred during producer initialization: %s",
                            exception.getMessage()), exception);
        }
    }

    private static SolaceJmsEventObserver attachObserver(BObject producer, String url, ProducerConfiguration config) {
        String name = config.destination() instanceof Topic topic ? topic.topicName()
                : config.destination() instanceof Queue queue ? queue.queueName() : null;
        String kind = config.destination() == null ? null : config.destination() instanceof Topic
                ? SolaceJmsObservabilityConstants.DESTINATION_KIND_TOPIC
                : SolaceJmsObservabilityConstants.DESTINATION_KIND_QUEUE;
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.forClient(url, name, kind, null, config.transacted()
                ? SolaceJmsEventObserver.Settlement.TRANSACTED : SolaceJmsEventObserver.Settlement.NONE);
        observer.attach(producer);
        return observer;
    }

    /**
     * Best-effort cleanup of a partially-initialized session/connection pair.
     *
     * @param session    JMS session to close, may be {@code null}
     * @param connection JMS connection to close, may be {@code null}
     */
    private static void closeQuietly(Session session, Connection connection) {
        try {
            if (session != null) {
                session.close();
            }
        } catch (JMSException ignored) {
            // best-effort cleanup
        }
        try {
            if (connection != null) {
                connection.close();
            }
        } catch (JMSException ignored) {
            // best-effort cleanup
        }
    }

    /**
     * Sends a message to a destination in the Solace message broker.
     *
     * @param env               Ballerina runtime environment of the call
     * @param producer          Ballerina producer object
     * @param bMessage          Ballerina Solace JMS message representation
     * @param bDestination      Ballerina destination configuration for this call, or {@code null}
     *                          to use the producer's configured default destination
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object send(Environment env, BObject producer, BMap<BString, Object> bMessage,
                              Object bDestination) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(producer);
        BString topicName = bDestination instanceof BMap<?, ?> map ? (BString) map.get(TOPIC_NAME) : null;
        BString queueName = bDestination instanceof BMap<?, ?> map ? (BString) map.get(QUEUE_NAME) : null;
        String destinationName = topicName != null ? topicName.getValue()
                : queueName != null ? queueName.getValue() : observer.getDestinationName();
        String destinationKind = topicName != null ? SolaceJmsObservabilityConstants.DESTINATION_KIND_TOPIC
                : queueName != null ? SolaceJmsObservabilityConstants.DESTINATION_KIND_QUEUE
                : observer.getDestinationKind();
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer, destinationName, destinationKind);
        MessageProducer nativeProducer = (MessageProducer) producer.getNativeData(NATIVE_PRODUCER);
        Session nativeSession = (Session) producer.getNativeData(NATIVE_SESSION);
        if (nativeProducer == null || nativeSession == null) {
            observer.published(destinationName, destinationKind, false, 0);
            return CommonUtils.createError("Cannot send message: producer is not initialized or already closed");
        }

        CompletableFuture<Object> future = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                if (bDestination == null && nativeProducer.getDestination() == null) {
                    observer.published(destinationName, destinationKind, false, 0);
                    future.complete(CommonUtils.createError(
                            "No destination specified: configure 'destination' in ProducerConfiguration " +
                                    "or pass a destination to send()"));
                    return;
                }

                Message message = MessageConverter.toJmsMessage(nativeSession, bMessage);
                SolaceJmsTracingUtil.injectTraceContext(callContext, message);
                long payloadSize = observer.payloadSize(message, bMessage.get(PAYLOAD));
                int deliveryMode = MessageConverter.resolveDeliveryMode(bMessage, nativeProducer.getDeliveryMode());
                int priority = MessageConverter.resolvePriority(bMessage, nativeProducer.getPriority());
                long timeToLive = MessageConverter.resolveTimeToLive(bMessage, nativeProducer.getTimeToLive());
                if (bDestination != null) {
                    Destination destination = createDestination(nativeSession,
                            ProducerConfiguration.getDestination((BMap<BString, Object>) bDestination));
                    nativeProducer.send(destination, message, deliveryMode, priority, timeToLive);
                } else {
                    nativeProducer.send(message, deliveryMode, priority, timeToLive);
                }
                observer.reachedBroker();
                SolaceJmsTracingUtil.tracePublish(callContext, observer, message, payloadSize);
                observer.published(destinationName, destinationKind, true, payloadSize);
                future.complete(null);
            } catch (JMSException exception) {
                observer.failed(exception);
                observer.published(destinationName, destinationKind, false, 0);
                future.complete(CommonUtils.createError(
                        String.format("Error occurred while sending message to Solace broker: %s",
                                exception.getMessage()), exception));
            } catch (Exception exception) {
                observer.published(destinationName, destinationKind, false, 0);
                future.complete(CommonUtils.createError(
                        String.format("Unexpected error occurred while sending message: %s",
                                exception.getMessage()), exception));
            }
        });

        try {
            return future.get();
        } catch (Exception exception) {
            return CommonUtils.createError(
                    String.format("Error occurred while waiting for operation to complete: %s",
                            exception.getMessage()), exception);
        }
    }

    /**
     * Commits all messages done in this transaction and releases any locks currently held.
     *
     * @param env       Ballerina runtime environment of the call
     * @param producer  Ballerina producer object
     * @return          {@code null} on success, or Ballerina {@code jms:Error} if the session is not using a local
     *                  transaction or if the broker fails to commit the transaction due to some internal error
     */
    public static Object commit(Environment env, BObject producer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(producer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) producer.getNativeData(NATIVE_SESSION);
        if (nativeSession == null) {
            return CommonUtils.createError("Cannot commit transaction: session is not initialized or already closed");
        }
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        try {
            nativeSession.commit();
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.committed(work, null), false, work);
            return null;
        } catch (JMSException exception) {
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.committed(work, exception), true, work);
            return CommonUtils.createError(
                    String.format("Error occurred while committing the transaction: %s",
                            exception.getMessage()), exception);
        }
    }

    /**
     * Rolls back any messages done in this transaction and releases any locks currently held.
     *
     * @param env      Ballerina runtime environment of the call
     * @param producer Ballerina producer object
     * @return {@code null} on success, or Ballerina {@code jms:Error} if the session is not using
     * a local transaction or if the broker fails to roll back the transaction due to some internal error
     */
    public static Object rollback(Environment env, BObject producer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(producer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) producer.getNativeData(NATIVE_SESSION);
        if (nativeSession == null) {
            return CommonUtils.createError("Cannot rollback transaction: session is not initialized or already closed");
        }
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        try {
            nativeSession.rollback();
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.rolledBack(work, null), false, work);
            return null;
        } catch (JMSException exception) {
            observer.rolledBack(work, exception);
            return CommonUtils.createError(
                    String.format("Error occurred while rolling back the transaction: %s",
                            exception.getMessage()), exception);
        }
    }

    /**
     * Closes the message producer and the underlying connection.
     *
     * @param env      Ballerina runtime environment of the call
     * @param producer Ballerina producer object
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object close(Environment env, BObject producer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(producer);
        SolaceJmsTracingUtil.startCall(env, observer);
        try {
            MessageProducer nativeProducer = (MessageProducer) producer.getNativeData(NATIVE_PRODUCER);
            Session nativeSession = (Session) producer.getNativeData(NATIVE_SESSION);
            Connection nativeConnection = (Connection) producer.getNativeData(NATIVE_CONNECTION);

            if (nativeProducer != null) {
                nativeProducer.close();
            }
            if (nativeSession != null) {
                nativeSession.close();
            }
            if (nativeConnection != null) {
                nativeConnection.close();
            }

            return null;
        } catch (JMSException exception) {
            return CommonUtils.createError(
                    String.format("Error occurred while closing the message producer: %s",
                            exception.getMessage()), exception);
        } finally {
            observer.closed();
        }
    }

    static Destination createDestination(Session session,
                                          io.ballerina.lib.solace.jms.producer.Destination destination)
            throws JMSException {
        if (destination instanceof Topic topic) {
            return session.createTopic(topic.topicName());
        } else if (destination instanceof Queue queue) {
            return session.createQueue(queue.queueName());
        }
        throw new IllegalArgumentException("Unknown destination type: " + destination.getClass().getName());
    }
}
