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

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What one JMS session has outstanding: the messages received and not settled, and the messages sent in an
 * uncommitted transaction. JMS settles a session as a whole: one acknowledge, commit or rollback covers everything in
 * it, so counts are enough and nothing is kept per message except the spans to link to, which are capped.
 *
 * <p>Not thread safe: {@link SolaceJmsEventObserver} guards the one a session is filling, and hands it over whole to
 * the call that settles it.
 */
public final class SolaceJmsPendingWork {

    /**
     * A span that handled a message.
     *
     * @param handedOutBy    trace context of the receive or send span, or the observer context of a handler run,
     *                       whose span exists only once the runtime starts it
     * @param publishContext trace context the received message carries, empty when there is none
     * @param attributes     tags that identify the message
     */
    record SpanSource(Object handedOutBy, Map<String, String> publishContext, Map<String, String> attributes) {
    }

    /**
     * Messages sent to one destination in the transaction.
     *
     * @param template the low-cardinality name of the destination
     * @param kind     queue or topic
     * @param count    the number of messages
     * @param bytes    their payload bytes
     */
    record Published(String template, String kind, long count, long bytes) {
    }

    private long received;
    private long generation;
    private long sent;
    private final Map<List<String>, Published> publishes = new LinkedHashMap<>();
    private final List<SpanSource> spanSources = new ArrayList<>();

    void addReceived() {
        received++;
    }

    void addPublished(String template, String kind, long bytes) {
        sent++;
        publishes.merge(List.of(template, kind), new Published(template, kind, 1, bytes),
                (total, one) -> new Published(template, kind, total.count() + 1, total.bytes() + one.bytes()));
    }

    void addSpanSource(SpanSource source) {
        if (spanSources.size() < SolaceJmsObservabilityConstants.MAX_SPAN_LINKS) {
            spanSources.add(source);
        }
    }

    /**
     * Puts back the work of a call that settled nothing, ahead of what the session did since.
     */
    void mergeInto(SolaceJmsPendingWork current) {
        current.received += received;
        current.sent += sent;
        for (Published published : publishes.values()) {
            current.publishes.merge(List.of(published.template(), published.kind()), published,
                    (a, b) -> new Published(a.template(), a.kind(), a.count() + b.count(), a.bytes() + b.bytes()));
        }
        List<SpanSource> later = new ArrayList<>(current.spanSources);
        current.spanSources.clear();
        spanSources.forEach(current::addSpanSource);
        later.forEach(current::addSpanSource);
    }

    void takenInGeneration(long connectionGeneration) {
        generation = connectionGeneration;
    }

    long generation() {
        return generation;
    }

    long received() {
        return received;
    }

    /**
     * The number of messages sent and received.
     */
    long operations() {
        return received + sent;
    }

    Collection<Published> publishes() {
        return List.copyOf(publishes.values());
    }

    List<SpanSource> spanSources() {
        return List.copyOf(spanSources);
    }
}
