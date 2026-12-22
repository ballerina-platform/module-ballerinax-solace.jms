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

package io.ballerina.lib.solace.jms.consumer;

import com.solacesystems.jms.SolConnectionFactory;
import com.solacesystems.jms.SolJmsUtility;
import io.ballerina.lib.solace.jms.BallerinaSolaceDatabindingException;
import io.ballerina.lib.solace.jms.BallerinaSolaceException;
import io.ballerina.lib.solace.jms.CommonUtils;
import io.ballerina.lib.solace.jms.config.ConnectionConfiguration;
import io.ballerina.lib.solace.jms.observability.SolaceJmsEventObserver;
import io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants;
import io.ballerina.lib.solace.jms.observability.SolaceJmsPendingWork;
import io.ballerina.lib.solace.jms.observability.SolaceJmsTracingUtil;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BDecimal;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BTypedesc;
import io.ballerina.runtime.observability.ObserverContext;

import java.math.BigDecimal;
import java.util.Hashtable;
import java.util.concurrent.CompletableFuture;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.Session;

/**
 * Actions class for {@link javax.jms.MessageConsumer} with utility methods to invoke as inter-op functions.
 */
public final class Actions {

    private static final String NATIVE_CONSUMER = "native.consumer";
    private static final String NATIVE_SESSION = "native.session";
    private static final String NATIVE_CONNECTION = "native.connection";
    private static final String NATIVE_DESTINATION = "native.destination";

    private Actions() {
    }

    /**
     * Creates a {@link javax.jms.MessageConsumer} using the broker URL and consumer configurations.
     *
     * @param consumer Ballerina consumer object
     * @param url      Solace broker URL
     * @param config   Ballerina consumer configurations
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object init(BObject consumer, BString url, BMap<BString, Object> config) {
        try {
            ConsumerConfiguration consumerConfig = new ConsumerConfiguration(config);
            ConnectionConfiguration connConfig = consumerConfig.connectionConfig();
            SubscriptionConfig subscriptionConfig = consumerConfig.subscriptionConfig();
            SolaceJmsEventObserver observer = attachObserver(consumer, url.getValue(), connConfig, subscriptionConfig);

            Hashtable<String, Object> connectionProps = CommonUtils.buildConnectionProperties(
                    url.getValue(), connConfig);
            SolConnectionFactory connectionFactory = SolJmsUtility.createConnectionFactory(connectionProps);

            // Configure transport mode from connection configuration
            connectionFactory.setDirectTransport(connConfig.directTransport());
            connectionFactory.setDirectOptimized(connConfig.directOptimized());
            CommonUtils.applyConnectionFactorySettings(connectionFactory, connConfig);
            CommonUtils.applyFlowControlSettings(connectionFactory, connConfig);

            Connection connection = connectionFactory.createConnection();
            observer.watch(connection);
            connection.start();

            // Create session with acknowledgement mode from subscription config
            int ackMode = subscriptionConfig.ackMode().getJmsMode();
            boolean transacted = (ackMode == Session.SESSION_TRANSACTED);
            Session session = connection.createSession(transacted, ackMode);

            // Create consumer based on subscription config
            ConsumerCreationResult result = ConsumerUtils.createConsumer(session, subscriptionConfig);
            observer.destinationResolved(result.destinationName());

            consumer.addNativeData(NATIVE_CONSUMER, result.consumer());
            consumer.addNativeData(NATIVE_SESSION, session);
            consumer.addNativeData(NATIVE_CONNECTION, connection);
            consumer.addNativeData(NATIVE_DESTINATION, result.destinationName());

            return null;
        } catch (JMSException exception) {
            SolaceJmsEventObserver.of(consumer).closed();
            return CommonUtils.createError(
                    String.format("Error occurred while initializing the Solace MessageConsumer: %s",
                            exception.getMessage()), exception);
        } catch (Exception exception) {
            SolaceJmsEventObserver.of(consumer).closed();
            return CommonUtils.createError(
                    String.format("Unexpected error occurred during consumer initialization: %s",
                            exception.getMessage()), exception);
        }
    }

    private static SolaceJmsEventObserver attachObserver(BObject consumer, String url,
                                                         ConnectionConfiguration connConfig,
                                                         SubscriptionConfig subscriptionConfig) {
        int ackMode = subscriptionConfig.ackMode().getJmsMode();
        SolaceJmsEventObserver observer = switch (subscriptionConfig) {
            case QueueConfig queue -> SolaceJmsEventObserver.forClient(url, queue.queueName(),
                    SolaceJmsObservabilityConstants.DESTINATION_KIND_QUEUE, null,
                    SolaceJmsEventObserver.settlementOf(ackMode, false,
                            SolaceJmsEventObserver.Settlement.ON_DELIVERY));
            case TopicConfig topic -> SolaceJmsEventObserver.forClient(url, topic.topicName(),
                    SolaceJmsObservabilityConstants.DESTINATION_KIND_TOPIC, topic.subscriberName(),
                    SolaceJmsEventObserver.settlementOf(ackMode,
                            connConfig.directTransport() && topic.durability() == Durability.TEMPORARY,
                            SolaceJmsEventObserver.Settlement.ON_DELIVERY));
        };
        observer.attach(consumer);
        return observer;
    }

    /**
     * Receives the next message from the Solace broker within the specified timeout.
     *
     * @param env       Ballerina runtime environment of the call
     * @param consumer  Ballerina consumer object
     * @param timeout   Timeout in seconds, or {@code null} to block indefinitely
     * @param bTypedesc Expected message type
     * @return Ballerina message, {@code null} if no message available, or {@code jms:Error} on failure
     */
    public static Object receive(Environment env, BObject consumer, Object timeout, BTypedesc bTypedesc) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(consumer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        MessageConsumer nativeConsumer = (MessageConsumer) consumer.getNativeData(NATIVE_CONSUMER);

        CompletableFuture<Object> future = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                BigDecimal timeoutDecimal =
                        timeout instanceof BDecimal bDecimal ? bDecimal.decimalValue() : BigDecimal.ZERO;
                long timeoutMillis = timeoutDecimal.multiply(BigDecimal.valueOf(1000)).longValue();
                Message message = nativeConsumer.receive(timeoutMillis);

                if (message == null) {
                    future.complete(null);
                } else {
                    future.complete(toBallerinaMessage(observer, callContext, message, bTypedesc));
                }
            } catch (JMSException exception) {
                observer.failed(exception);
                future.complete(CommonUtils.createError(
                        String.format("Error occurred while receiving message from Solace broker: %s",
                                exception.getMessage()), exception));
            } catch (BallerinaSolaceDatabindingException exception) {
                future.complete(CommonUtils.createError(exception.getMessage(), exception));
            } catch (Exception exception) {
                future.complete(CommonUtils.createError(
                        String.format("Unexpected error occurred while receiving message: %s",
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
     * Receives the next message from the Solace broker if one is immediately available.
     *
     * @param env       Ballerina runtime environment of the call
     * @param consumer  Ballerina consumer object
     * @param bTypedesc Expected message type
     * @return Ballerina message, {@code null} if no message available, or {@code jms:Error} on failure
     */
    public static Object receiveNoWait(Environment env, BObject consumer, BTypedesc bTypedesc) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(consumer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        MessageConsumer nativeConsumer = (MessageConsumer) consumer.getNativeData(NATIVE_CONSUMER);

        CompletableFuture<Object> future = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                Message message = nativeConsumer.receiveNoWait();

                if (message == null) {
                    future.complete(null);
                } else {
                    future.complete(toBallerinaMessage(observer, callContext, message, bTypedesc));
                }
            } catch (JMSException exception) {
                observer.failed(exception);
                future.complete(CommonUtils.createError(
                        String.format("Error occurred while receiving message from Solace broker: %s",
                                exception.getMessage()), exception));
            } catch (BallerinaSolaceDatabindingException exception) {
                future.complete(CommonUtils.createError(exception.getMessage(), exception));
            } catch (Exception exception) {
                future.complete(CommonUtils.createError(
                        String.format("Unexpected error occurred while receiving message: %s",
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

    // Records the message as received before binding it: a message that cannot be bound has still left the broker
    private static BMap<BString, Object> toBallerinaMessage(SolaceJmsEventObserver observer,
                                                            ObserverContext callContext, Message message,
                                                            BTypedesc bTypedesc)
            throws JMSException, BallerinaSolaceException {
        SolaceJmsPendingWork work = observer.received(message);
        SolaceJmsTracingUtil.traceReceive(callContext, observer, message, work);
        long startNanos = System.nanoTime();
        BMap<BString, Object> ballerinaMessage;
        try {
            ballerinaMessage = MessageConverter.toBallerinaMessage(message, bTypedesc);
        } catch (Throwable t) {
            observer.bound(startNanos, t);
            observer.skipped(SolaceJmsObservabilityConstants.REASON_VALIDATION_FAILED);
            throw t;
        }
        observer.bound(startNanos, null);
        observer.shareWith(ballerinaMessage);
        return ballerinaMessage;
    }

    /**
     * Acknowledges the specified message.
     *
     * @param env      Ballerina runtime environment of the call
     * @param consumer Ballerina consumer object
     * @param message  Ballerina message to acknowledge
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object ack(Environment env, BObject consumer, BMap<BString, Object> message) {
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, SolaceJmsEventObserver.of(consumer));
        // The acknowledgement goes to the session the message came from, which can be another consumer's
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(message);
        try {
            // Retrieve the native JMS message stored in the Ballerina message
            Message nativeMessage = (Message) message.getNativeData(MessageConverter.NATIVE_MESSAGE);
            if (nativeMessage == null) {
                return CommonUtils.createError("Cannot acknowledge message: native message not found");
            }

            // Acknowledge the message (acknowledges all messages in the session for CLIENT_ACKNOWLEDGE mode)
            SolaceJmsPendingWork work = observer.beginAcknowledge();
            try {
                nativeMessage.acknowledge();
            } catch (JMSException exception) {
                SolaceJmsTracingUtil.traceAcknowledge(callContext, nativeMessage,
                        observer.acknowledged(work, exception), work);
                throw exception;
            }
            SolaceJmsTracingUtil.traceAcknowledge(callContext, nativeMessage, observer.acknowledged(work, null),
                    work);

            return null;
        } catch (JMSException exception) {
            return CommonUtils.createError(
                    String.format("Error occurred while acknowledging the message: %s",
                            exception.getMessage()), exception);
        }
    }

    /**
     * Commits all messages received in this transaction and releases any locks currently held.
     *
     * @param env      Ballerina runtime environment of the call
     * @param consumer Ballerina consumer object
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object commit(Environment env, BObject consumer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(consumer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) consumer.getNativeData(NATIVE_SESSION);
        if (nativeSession == null) {
            return CommonUtils.createError("Cannot commit transaction: session is not initialized");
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
     * Rolls back any messages received in this transaction and releases any locks currently held.
     *
     * @param env      Ballerina runtime environment of the call
     * @param consumer Ballerina consumer object
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object rollback(Environment env, BObject consumer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(consumer);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) consumer.getNativeData(NATIVE_SESSION);
        if (nativeSession == null) {
            return CommonUtils.createError("Cannot rollback transaction: session is not initialized");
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
     * Closes the message consumer and the underlying connection.
     *
     * @param env      Ballerina runtime environment of the call
     * @param consumer Ballerina consumer object
     * @return {@code null} on success, or Ballerina {@code jms:Error} on failure
     */
    public static Object close(Environment env, BObject consumer) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(consumer);
        SolaceJmsTracingUtil.startCall(env, observer);
        try {
            MessageConsumer nativeConsumer = (MessageConsumer) consumer.getNativeData(NATIVE_CONSUMER);
            Session nativeSession = (Session) consumer.getNativeData(NATIVE_SESSION);
            Connection nativeConnection = (Connection) consumer.getNativeData(NATIVE_CONNECTION);

            if (nativeConsumer != null) {
                nativeConsumer.close();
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
                    String.format("Error occurred while closing the message consumer: %s",
                            exception.getMessage()), exception);
        } finally {
            observer.closed();
        }
    }

    /**
     * Returns the resolved name of the destination (queue or topic) this consumer is bound to. For a TEMPORARY
     * queue created without a name, this is the provider-generated name.
     *
     * @param env      Ballerina runtime environment of the call
     * @param consumer the Ballerina consumer object
     * @return the destination name
     */
    public static BString destinationName(Environment env, BObject consumer) {
        SolaceJmsTracingUtil.startCall(env, SolaceJmsEventObserver.of(consumer));
        String destinationName = (String) consumer.getNativeData(NATIVE_DESTINATION);
        return StringUtils.fromString(destinationName);
    }
}
