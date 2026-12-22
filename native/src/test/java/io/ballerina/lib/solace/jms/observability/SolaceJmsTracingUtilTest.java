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

import com.solacesystems.jms.message.SolTextMessage;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserverContext;
import org.testng.Assert;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import javax.jms.JMSException;
import javax.jms.Message;

/**
 * Tests trace context propagation in message properties, and the links of settlement spans.
 */
public class SolaceJmsTracingUtilTest {

    private static final Map<String, String> PUBLISH = context("a");
    private static final Map<String, String> RECEIVE = context("b");
    private static final Map<String, String> OTHER = context("c");

    private static Map<String, String> context(String span) {
        return Map.of("traceparent", "00-" + "1".repeat(32) + "-" + span.repeat(16) + "-01");
    }

    private static SolaceJmsPendingWork.SpanSource source(Object handedOutBy, Map<String, String> publish) {
        return new SolaceJmsPendingWork.SpanSource(handedOutBy, publish, Map.of("event.id", "ID:1"));
    }

    @Test
    public void testTraceContextSurvivesTheMessage() throws JMSException {
        Message message = new SolTextMessage();
        Assert.assertTrue(SolaceJmsTracingUtil.traceHeadersOf(message).isEmpty());
        SolaceJmsTracingUtil.inject(Map.of("traceparent", PUBLISH.get("traceparent"), "tracestate", "",
                "baggage", "k=v"), message);
        Assert.assertFalse(message.propertyExists("tracestate"), "An empty header is not sent");
        Assert.assertEquals(SolaceJmsTracingUtil.traceHeadersOf(message),
                Map.of("traceparent", PUBLISH.get("traceparent"), "baggage", "k=v"));
    }

    @Test
    public void testTraceContextOfTheApplicationWins() throws JMSException {
        Message message = new SolTextMessage();
        message.setStringProperty("traceparent", OTHER.get("traceparent"));
        SolaceJmsTracingUtil.inject(Map.of("traceparent", PUBLISH.get("traceparent"), "tracestate", "a=b"), message);
        Assert.assertEquals(SolaceJmsTracingUtil.traceHeadersOf(message), OTHER);

        Message withBaggage = new SolTextMessage();
        withBaggage.setStringProperty("baggage", "mine=1");
        SolaceJmsTracingUtil.inject(Map.of("traceparent", PUBLISH.get("traceparent"), "baggage", "k=v"), withBaggage);
        Assert.assertEquals(withBaggage.getStringProperty("baggage"), "mine=1");
        Assert.assertTrue(withBaggage.propertyExists("traceparent"));
    }

    @Test
    public void testNoTraceparentMeansNoContext() throws JMSException {
        Message message = new SolTextMessage();
        message.setStringProperty("tracestate", "a=b");
        Assert.assertTrue(SolaceJmsTracingUtil.traceHeadersOf(message).isEmpty());
    }

    @Test
    public void testHandlerSpanContinuesThePublisher() {
        SolaceJmsDeliveryObserverContext context = new SolaceJmsDeliveryObserverContext(PUBLISH, Map.of());
        Assert.assertEquals(context.getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES), PUBLISH);
        Assert.assertNull(new SolaceJmsDeliveryObserverContext(Map.of(), Map.of())
                .getProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES));
        context.setSpan(null);
        Assert.assertNull(context.getSpan());
    }

    @Test
    public void testLinksOfSettlement() {
        SolaceJmsPendingWork work = new SolaceJmsPendingWork();
        work.addSpanSource(source(RECEIVE, PUBLISH));
        work.addSpanSource(source(OTHER, Map.of()));
        // A handler run whose span never started has nothing to link to
        work.addSpanSource(source(new ObserverContext(), Map.of()));

        List<SolaceJmsSpanLink> links = SolaceJmsTracingUtil.linksOf(work, true, Map.of());
        Assert.assertEquals(links.stream().map(SolaceJmsSpanLink::traceContext).toList(),
                List.of(PUBLISH, RECEIVE, OTHER));
        Assert.assertEquals(links.get(0).attributes(), Map.of("event.id", "ID:1"));
        Assert.assertEquals(SolaceJmsTracingUtil.linksOf(work, false, RECEIVE).stream()
                .map(SolaceJmsSpanLink::traceContext).toList(), List.of(OTHER), "A span does not link to its parent");
    }

    @Test
    public void testLinksAreCapped() {
        SolaceJmsPendingWork work = new SolaceJmsPendingWork();
        for (int i = 0; i < 200; i++) {
            work.addReceived();
            work.addSpanSource(source(RECEIVE, PUBLISH));
        }
        Assert.assertEquals(SolaceJmsTracingUtil.linksOf(work, false, Map.of()).size(), 128);
        Assert.assertEquals(SolaceJmsTracingUtil.linksOf(work, true, Map.of()).size(), 128);
        // The count is not capped, so a batch size is always right
        Assert.assertEquals(work.received(), 200);
    }

    @Test
    public void testSameSpan() {
        Assert.assertTrue(SolaceJmsSpanLink.sameSpan(PUBLISH, context("a")));
        Assert.assertFalse(SolaceJmsSpanLink.sameSpan(PUBLISH, RECEIVE));
        Assert.assertFalse(SolaceJmsSpanLink.sameSpan(PUBLISH, Map.of()));
        Assert.assertFalse(SolaceJmsSpanLink.sameSpan(Map.of("traceparent", "x"), Map.of("traceparent", "x")));
    }

    @Test
    public void testLinksAreSkippedOnOlderRuntimes() {
        AtomicInteger calls = new AtomicInteger();
        try {
            SolaceJmsSpanLink.addWith(calls::incrementAndGet);
            Assert.assertTrue(SolaceJmsSpanLink.isSupported());
            SolaceJmsSpanLink.addWith(() -> {
                calls.incrementAndGet();
                throw new NoSuchMethodError("addLink");
            });
            Assert.assertFalse(SolaceJmsSpanLink.isSupported());
            SolaceJmsSpanLink.addWith(calls::incrementAndGet);
            Assert.assertEquals(calls.get(), 2);
        } finally {
            SolaceJmsSpanLink.setSupported(true);
        }
    }

    @Test
    public void testMessageTags() throws JMSException {
        SolTextMessage message = new SolTextMessage();
        message.setText("abc");
        message.setJMSMessageID("ID:1");
        message.setJMSCorrelationID("corr");
        message.setJMSTimestamp(5);
        message.setJMSXDeliveryCount(3);
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.forClient("smf://h", "t/*", "topic", "sub",
                SolaceJmsEventObserver.Settlement.NONE);
        Map<String, String> tags = SolaceJmsTracingUtil.deliveryTags(observer, message);
        Assert.assertEquals(tags, Map.of("event.id", "ID:1", "event.correlation_id", "corr", "event.created", "5",
                "event.size", "3", "event.redelivery_count", "2"));
        Assert.assertEquals(SolaceJmsTracingUtil.standardSpanTags(observer), Map.of("server.address", "h",
                "server.port", "55555", "destination.name", "t/*", "destination.kind", "topic",
                "consumer.group", "sub", "event.type", "message"));
    }

    @Test
    public void testNothingIsTracedWhenTracingIsOff() {
        SolaceJmsTracingUtil.injectTraceContext(new ObserverContext(), null);
        SolaceJmsTracingUtil.tracePublish(new ObserverContext(), null, null, 0);
        SolaceJmsTracingUtil.traceReceive(null, null, null, null);
        SolaceJmsTracingUtil.traceAcknowledge(null, null, "accepted", null);
        SolaceJmsTracingUtil.traceTransactionEnd(null, "committed", false, null);
    }
}
