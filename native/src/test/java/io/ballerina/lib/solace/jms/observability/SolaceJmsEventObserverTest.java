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
import com.solacesystems.jcsmp.transaction.TransactionResultUnknownException;
import com.solacesystems.jms.IncompleteLargeMessageException;
import com.solacesystems.jms.events.SolReconnectedEvent;
import com.solacesystems.jms.events.SolReconnectingEvent;
import com.solacesystems.jms.message.SolMapMessage;
import com.solacesystems.jms.message.SolMessage;
import com.solacesystems.jms.message.SolTextMessage;
import io.ballerina.lib.solace.jms.observability.SolaceJmsEventObserver.Settlement;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserverContext;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.Session;

import static io.ballerina.lib.solace.jms.observability.ObservabilityTestSupport.bytes;
import static io.ballerina.lib.solace.jms.observability.ObservabilityTestSupport.events;
import static io.ballerina.lib.solace.jms.observability.ObservabilityTestSupport.inflight;
import static io.ballerina.lib.solace.jms.observability.ObservabilityTestSupport.links;
import static io.ballerina.lib.solace.jms.observability.ObservabilityTestSupport.withNativeData;

/**
 * Tests the bookkeeping behind the {@code event_*} metrics: what one acknowledge, commit, close or connection loss
 * settles, and that nothing is settled twice.
 */
public class SolaceJmsEventObserverTest {

    private static final String URL = "smf://localhost:55555";
    private static final JMSException FAILURE = new JMSException("failed", "code");

    @BeforeMethod
    public void enableMetrics() {
        ObservabilityTestSupport.enableMetrics();
    }

    @AfterMethod
    public void disableMetrics() {
        ObservabilityTestSupport.disableMetrics();
    }

    private static SolaceJmsEventObserver client(Settlement settlement) {
        return SolaceJmsEventObserver.forClient(URL, "orders", "queue", null, settlement);
    }

    private static Message text(String content) throws JMSException {
        SolTextMessage message = new SolTextMessage();
        message.setText(content);
        return message;
    }

    private static JMSException linkedTo(Exception cause) {
        JMSException exception = new JMSException("failed");
        exception.setLinkedException(cause);
        return exception;
    }

    @Test
    public void testAcknowledgeSettlesTheWholeSessionOnce() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        observer.received(text("abc"));
        observer.received(text("de"));
        Assert.assertEquals(inflight(), 2.0);
        Assert.assertEquals(bytes("inbound"), 5.0);

        Assert.assertEquals(observer.acknowledged(observer.beginAcknowledge(), null), "accepted");
        Assert.assertNull(observer.acknowledged(observer.beginAcknowledge(), null));
        Assert.assertEquals(events("settled", "accepted", "none"), 2);
        Assert.assertEquals(events("settled"), 2);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testFailedAcknowledgeReleasesTheMessages() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        observer.received(text("a"));
        Assert.assertEquals(observer.acknowledged(observer.beginAcknowledge(), FAILURE), "released");
        Assert.assertEquals(events("settled", "released", "ack_failed"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testAcknowledgeInOtherModesSettlesNothing() throws JMSException {
        for (Settlement settlement : new Settlement[]{Settlement.NONE, Settlement.TRANSACTED, Settlement.ON_RETURN}) {
            SolaceJmsEventObserver observer = client(settlement);
            observer.received(text("a"));
            SolaceJmsPendingWork work = observer.beginAcknowledge();
            Assert.assertNull(work, settlement.name());
            Assert.assertNull(observer.acknowledged(work, null), settlement.name());
        }
        Assert.assertEquals(events("settled"), 0);
    }

    @Test
    public void testProviderAcknowledgement() throws JMSException {
        client(Settlement.ON_DELIVERY).received(text("a"));
        Assert.assertEquals(events("settled", "accepted", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);

        SolaceJmsEventObserver onReturn = client(Settlement.ON_RETURN);
        onReturn.received(text("a"));
        Assert.assertEquals(inflight(), 1.0);
        onReturn.listenerReturned();
        onReturn.listenerReturned();
        Assert.assertEquals(events("settled", "accepted", "none"), 2);
        Assert.assertEquals(inflight(), 0.0);

        SolaceJmsEventObserver direct = client(Settlement.NONE);
        direct.received(text("a"));
        direct.listenerReturned();
        direct.closed();
        Assert.assertEquals(events("settled"), 2);
    }

    @Test
    public void testCloseReleasesOnceAndLateSettlementIsNotCounted() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        observer.received(text("a"));
        observer.closed();
        observer.closed();
        Assert.assertNull(observer.acknowledged(observer.beginAcknowledge(), null));
        observer.received(text("late"));
        Assert.assertEquals(events("settled", "released", "none"), 1);
        Assert.assertEquals(events("settled"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testCloseDuringAcknowledgeLeavesItsOutcome() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        observer.received(text("a"));
        SolaceJmsPendingWork work = observer.beginAcknowledge();
        observer.closed();
        Assert.assertEquals(observer.acknowledged(work, null), "accepted");
        Assert.assertEquals(events("settled"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testCommitPublishesAndAccepts() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.published("orders", "queue", true, 3);
        observer.published("orders", "queue", true, 4);
        observer.published("audit", "topic", true, 5);
        observer.published("orders", "queue", false, 0);
        observer.received(text("a"));
        // Only the failure is final before the commit
        Assert.assertEquals(events("published"), 1);

        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        Assert.assertEquals(work.operations(), 4);
        Assert.assertEquals(observer.committed(work, null), "committed");
        Assert.assertEquals(events("published", "success", "none"), 3);
        Assert.assertEquals(events("published", "failure", "none"), 1);
        Assert.assertEquals(bytes("outbound"), 12.0);
        Assert.assertEquals(events("settled", "accepted", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testFailedCommitRollsBack() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.published("orders", "queue", true, 3);
        observer.received(text("a"));
        Assert.assertEquals(observer.committed(observer.beginTransactionEnd(), FAILURE), "rolled_back");
        Assert.assertEquals(events("published", "failure", "none"), 1);
        Assert.assertEquals(events("settled", "released", "commit_failed"), 1);
        Assert.assertEquals(bytes("outbound"), 0.0);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testCommitWithUnknownResultCountsNoOutcome() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.published("orders", "queue", true, 3);
        observer.received(text("a"));
        Assert.assertEquals(observer.committed(observer.beginTransactionEnd(),
                linkedTo(new TransactionResultUnknownException("unknown"))), "unknown");
        Assert.assertEquals(events("published"), 0);
        Assert.assertEquals(events("settled"), 0);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testRollbackReleasesAndPublishesNothing() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.published("orders", "queue", true, 3);
        observer.received(text("a"));
        Assert.assertEquals(observer.rolledBack(observer.beginTransactionEnd(), null), "rolled_back");
        Assert.assertEquals(events("published"), 0);
        Assert.assertEquals(events("settled", "released", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testFailedRollbackKeepsTheTransactionOpen() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.published("orders", "queue", true, 3);
        observer.received(text("a"));
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        observer.published("orders", "queue", true, 2);
        Assert.assertNull(observer.rolledBack(work, FAILURE));
        Assert.assertEquals(events("settled"), 0);
        Assert.assertEquals(inflight(), 1.0);
        Assert.assertEquals(observer.committed(observer.beginTransactionEnd(), null), "committed");
        Assert.assertEquals(events("published", "success", "none"), 2);
        Assert.assertEquals(bytes("outbound"), 5.0);
        Assert.assertEquals(inflight(), 0.0);

        // A close while the rollback runs has given the session up, so the messages are released after all
        observer.received(text("b"));
        work = observer.beginTransactionEnd();
        observer.closed();
        Assert.assertNull(observer.rolledBack(work, FAILURE));
        Assert.assertEquals(events("settled", "released", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testFailedRollbackAfterConnectionLossReleasesOnce() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.TRANSACTED);
        observer.received(text("a"));
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        observer.onEvent(new SolReconnectingEvent());
        Assert.assertNull(observer.rolledBack(work, FAILURE));
        // The broker delivers the message again after the reconnect, so it is not put back in flight
        Assert.assertEquals(events("settled", "released", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);
        observer.received(text("a"));
        Assert.assertEquals(inflight(), 1.0);
        observer.closed();
        Assert.assertEquals(events("settled", "released", "none"), 2);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testLateSpanOfAReleasedMessageIsDropped() throws JMSException {
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        SolaceJmsPendingWork.SpanSource lost = new SolaceJmsPendingWork.SpanSource(Map.of(), Map.of(), Map.of());
        SolaceJmsPendingWork.SpanSource kept = new SolaceJmsPendingWork.SpanSource(
                Map.of("k", "v"), Map.of(), Map.of());
        SolaceJmsPendingWork released = observer.received(text("a"));
        observer.onEvent(new SolReconnectingEvent());
        SolaceJmsPendingWork current = observer.received(text("b"));
        observer.addSpanSource(released, lost);
        observer.addSpanSource(current, kept);
        observer.addSpanSource(null, lost);
        // The acknowledgement settles only the second message, so it links to that one alone
        Assert.assertEquals(observer.beginAcknowledge().spanSources(), List.of(kept));
        Assert.assertNull(client(Settlement.ON_DELIVERY).received(text("a")));
    }

    @Test
    public void testDisabledListenerKeepsNoServices() {
        ObservabilityTestSupport.disableMetrics();
        SolaceJmsEventObserver listener = SolaceJmsEventObserver.forListener(URL);
        for (int i = 0; i < 3; i++) {
            listener.forService("orders", "queue", null, Settlement.EXPLICIT).closed();
        }
        Assert.assertEquals(listener.serviceCount(), 0);
        ObservabilityTestSupport.enableMetrics();
        SolaceJmsEventObserver enabled = SolaceJmsEventObserver.forListener(URL);
        SolaceJmsEventObserver service = enabled.forService("orders", "queue", null, Settlement.EXPLICIT);
        Assert.assertEquals(enabled.serviceCount(), 1);
        service.closed();
        Assert.assertEquals(enabled.serviceCount(), 0);
    }

    @Test
    public void testTransactionEndWithoutTransaction() {
        SolaceJmsEventObserver notTransacted = client(Settlement.NONE);
        Assert.assertNull(notTransacted.committed(notTransacted.beginTransactionEnd(), FAILURE));
        Assert.assertNull(notTransacted.rolledBack(notTransacted.beginTransactionEnd(), FAILURE));
        SolaceJmsEventObserver closed = client(Settlement.TRANSACTED);
        closed.closed();
        Assert.assertNull(closed.beginTransactionEnd());
    }

    @Test
    public void testLinkFollowsTheConnection() throws JMSException {
        BObject producer = withNativeData(BObject.class);
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        observer.attach(producer);
        Assert.assertSame(SolaceJmsEventObserver.of(producer), observer);
        Assert.assertEquals(links(), 0.0);
        observer.watch(connection());
        Assert.assertEquals(links(), 1.0);

        observer.received(text("a"));
        observer.onEvent(new SolReconnectingEvent());
        Assert.assertEquals(links(), 0.0);
        // The broker delivers the message again after the reconnect, as a new delivery
        Assert.assertEquals(events("settled", "released", "none"), 1);
        Assert.assertEquals(inflight(), 0.0);
        observer.onEvent(new SolReconnectedEvent());
        Assert.assertEquals(links(), 1.0);

        observer.failed(FAILURE);
        observer.failed(linkedTo(new JCSMPFlowTransportException("flow")));
        Assert.assertEquals(links(), 1.0);
        observer.failed(linkedTo(new JCSMPTransportException("down")));
        Assert.assertEquals(links(), 0.0);
        observer.reachedBroker();
        Assert.assertEquals(links(), 1.0);

        observer.onException(FAILURE);
        // A message-only exception of another kind, such as an incomplete large message, keeps the link up
        observer.onException(new IncompleteLargeMessageException("incomplete"));
        Assert.assertEquals(links(), 1.0);
        observer.onException(new JMSException("gave up"));
        Assert.assertEquals(links(), 0.0);
        observer.closed();
        observer.reachedBroker();
        Assert.assertEquals(links(), 0.0);
    }

    // A connection that is not Solace's own, and whose listener cannot be set
    private static Connection connection() {
        return (Connection) Proxy.newProxyInstance(SolaceJmsEventObserverTest.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    throw new JMSException(method.getName());
                });
    }

    @Test
    public void testServicesShareTheListenersLink() throws JMSException {
        SolaceJmsEventObserver listener = SolaceJmsEventObserver.forListener(URL);
        listener.attach(withNativeData(BObject.class));
        SolaceJmsEventObserver first = listener.forService("orders", "queue", null, Settlement.EXPLICIT);
        SolaceJmsEventObserver second = listener.forService("audit", "topic", "sub", Settlement.TRANSACTED);
        first.received(text("a"));
        second.received(text("b"));
        Assert.assertEquals(links(), 1.0);

        listener.onEvent(new SolReconnectingEvent());
        Assert.assertEquals(links(), 0.0);
        Assert.assertEquals(events("settled", "released", "none"), 2);

        first.received(text("a"));
        Assert.assertEquals(links(), 1.0);
        first.closed();
        Assert.assertEquals(links(), 1.0, "Detaching a service closes no connection");
        second.received(text("b"));
        listener.closed();
        Assert.assertEquals(events("settled", "released", "none"), 4);
        Assert.assertEquals(links(), 0.0);
        Assert.assertEquals(inflight(), 0.0);
    }

    @Test
    public void testDisabledObserver() throws JMSException {
        ObservabilityTestSupport.disableMetrics();
        SolaceJmsEventObserver observer = client(Settlement.EXPLICIT);
        BObject object = withNativeData(BObject.class);
        BMap<?, ?> message = withNativeData(BMap.class);
        observer.shareWith(object);
        observer.shareWith(message);
        Assert.assertSame(SolaceJmsEventObserver.of(object), observer, "A disabled observer is still shared");
        Assert.assertSame(SolaceJmsEventObserver.of(message), observer);

        ObservabilityTestSupport.enableMetrics();
        observer.watch(connection());
        observer.received(text("a"));
        observer.skipped("none");
        observer.bound(0, null);
        observer.published("orders", "queue", true, 1);
        observer.listenerReturned();
        observer.closed();
        Assert.assertNull(observer.beginAcknowledge());
        Assert.assertNull(observer.beginTransactionEnd());
        Assert.assertNull(observer.tagRuntimeCall(null, null));
        Assert.assertEquals(observer.payloadSize(text("a"), null), 0);
        Assert.assertNull(SolaceJmsTracingUtil.createHandlerContext(observer, "onMessage", null, null));
        ObserverContext context = new ObserverContext();
        observer.tagRuntimeContext(context, null);
        Assert.assertTrue(context.getAllTags().isEmpty());
        Assert.assertEquals(events("received") + events("settled") + events("published"), 0);
        Assert.assertEquals(links(), 0.0);

        SolaceJmsEventObserver fallback = SolaceJmsEventObserver.of(withNativeData(BObject.class));
        Assert.assertFalse(fallback.isEnabled());
        Assert.assertSame(SolaceJmsEventObserver.of(withNativeData(BMap.class)), fallback);
    }

    @Test
    public void testRuntimeTags() {
        SolaceJmsEventObserver observer = client(Settlement.NONE);
        ObserverContext context = new ObserverContext();
        observer.tagRuntimeContext(context, null);
        Assert.assertEquals(context.getTag("module").getValue(), "solace.jms");
        Assert.assertEquals(context.getTag("protocol").getValue(), "smf");
        Assert.assertEquals(context.getTag("type").getValue(), "client");
        Assert.assertEquals(context.getTag("destination.template").getValue(), "orders");
        observer.destinationResolved("#P2P/QTMP/v:broker/123");
        observer.destinationResolved(null);
        observer.tagRuntimeContext(context, null);
        Assert.assertEquals(context.getTag("destination.template").getValue(), "#P2P/QTMP/*");
        Assert.assertEquals(observer.getDestinationName(), "#P2P/QTMP/v:broker/123");
        observer.tagRuntimeContext(context, "override");
        Assert.assertEquals(context.getTag("destination.template").getValue(), "override");
        // With only metrics on, the handler context is a plain one that carries the tags
        ObserverContext handler = SolaceJmsTracingUtil.createHandlerContext(observer, "onMessage", null, null);
        Assert.assertEquals(handler.getClass(), ObserverContext.class);
        Assert.assertEquals(handler.getTag("module").getValue(), "solace.jms");
    }

    @DataProvider
    public Object[][] servers() {
        return new Object[][]{
                {"smf://localhost:55554", "localhost", "55554"},
                {"smf://Broker.Example.COM", "broker.example.com", "55555"},
                {"smfs://broker", "broker", "55443"},
                {"tcps://broker/path", "broker", "55443"},
                {"ws://broker", "broker", "80"},
                {"https://broker", "broker", "443"},
                {"smfs://user:secret@broker:1234,smf://backup:5678", "broker", "1234"},
                {"broker:1234", "broker", "1234"},
                {"broker:", "broker", "55555"},
                {"smf://[::1]:1234", "::1", "1234"},
                {"smf://[::1]", "::1", "55555"},
                {"::1", "::1", "55555"},
                {"", "none", "none"},
                {null, "none", "none"},
                {"smf://", "none", "none"}
        };
    }

    @Test(dataProvider = "servers")
    public void testServerParsing(String url, String host, String port) {
        Assert.assertEquals(SolaceJmsEventObserver.parseServer(url), new String[]{host, port});
    }

    @Test
    public void testDestinationTemplate() {
        Assert.assertEquals(SolaceJmsEventObserver.destinationTemplate("orders"), "orders");
        Assert.assertEquals(SolaceJmsEventObserver.destinationTemplate("#P2P/QTMP/v:a/b"), "#P2P/QTMP/*");
        Assert.assertEquals(SolaceJmsEventObserver.destinationTemplate("#P2P/v:a/b"), "#P2P/*");
        Assert.assertEquals(SolaceJmsEventObserver.destinationTemplate(" "), "none");
        Assert.assertEquals(SolaceJmsEventObserver.destinationTemplate(null), "none");
    }

    @Test
    public void testSettlementOfAckMode() {
        Settlement auto = Settlement.ON_RETURN;
        Assert.assertEquals(SolaceJmsEventObserver.settlementOf(Session.SESSION_TRANSACTED, false, auto),
                Settlement.TRANSACTED);
        Assert.assertEquals(SolaceJmsEventObserver.settlementOf(Session.CLIENT_ACKNOWLEDGE, false, auto),
                Settlement.EXPLICIT);
        Assert.assertEquals(SolaceJmsEventObserver.settlementOf(Session.AUTO_ACKNOWLEDGE, false, auto), auto);
        Assert.assertEquals(SolaceJmsEventObserver.settlementOf(Session.DUPS_OK_ACKNOWLEDGE, false, auto), auto);
        Assert.assertEquals(SolaceJmsEventObserver.settlementOf(Session.CLIENT_ACKNOWLEDGE, true, auto),
                Settlement.NONE);
    }

    @Test
    public void testPayloadSize() throws JMSException {
        Assert.assertEquals(SolaceJmsEventObserver.payloadSize(text("h\u00e9")), 3);
        Assert.assertEquals(SolaceJmsEventObserver.payloadSize(new SolTextMessage()), 0);
        Assert.assertEquals(SolaceJmsEventObserver.payloadSize(new SolMessage()), 0);
        SolMapMessage map = new SolMapMessage();
        map.setString("s", "ab");
        map.setBoolean("b", true);
        map.setByte("y", (byte) 1);
        map.setShort("h", (short) 1);
        map.setInt("i", 1);
        map.setLong("l", 1L);
        map.setFloat("f", 1f);
        map.setDouble("d", 1d);
        map.setBytes("a", new byte[]{1, 2, 3});
        // Nine one-byte names, then the values in the order above
        Assert.assertEquals(SolaceJmsEventObserver.payloadSize(map), 9 + 2 + 1 + 1 + 2 + 4 + 8 + 4 + 8 + 3);
    }

    @Test
    public void testErrorType() {
        Assert.assertEquals(SolaceJmsEventObserver.errorType(null), "none");
        Assert.assertEquals(SolaceJmsEventObserver.errorType(FAILURE), "JMSException");
        Assert.assertEquals(SolaceJmsEventObserver.errorType(new Exception() { }), "_OTHER");
    }

    @Test
    public void testBrokerUnreachable() {
        Assert.assertTrue(SolaceJmsEventObserver.isBrokerUnreachable(new JCSMPTransportException("down")));
        Assert.assertTrue(SolaceJmsEventObserver.isBrokerUnreachable(
                new RuntimeException(linkedTo(new JCSMPTransportException("down")))));
        Assert.assertFalse(SolaceJmsEventObserver.isBrokerUnreachable(new JCSMPFlowTransportException("flow")));
        Assert.assertFalse(SolaceJmsEventObserver.isBrokerUnreachable(FAILURE));
    }
}
