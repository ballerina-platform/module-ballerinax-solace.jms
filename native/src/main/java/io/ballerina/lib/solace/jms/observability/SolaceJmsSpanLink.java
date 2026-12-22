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

import io.ballerina.runtime.observability.tracer.BSpan;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A link from a span to the trace context of another span, such as the publish of a received message.
 *
 * @param traceContext W3C trace context of the linked span
 * @param attributes   attributes of the link, which name the message
 */
record SolaceJmsSpanLink(Map<String, String> traceContext, Map<String, String> attributes) {

    // BSpan.addLink exists from Ballerina 2201.14.2; on earlier runtimes links are skipped
    private static final AtomicBoolean SUPPORTED = new AtomicBoolean(true);

    SolaceJmsSpanLink {
        traceContext = Map.copyOf(traceContext);
        attributes = Map.copyOf(attributes);
    }

    void addTo(BSpan span) {
        addWith(() -> span.addLink(traceContext, attributes));
    }

    static void addWith(Runnable addLink) {
        if (!SUPPORTED.get()) {
            return;
        }
        try {
            addLink.run();
        } catch (NoSuchMethodError e) {
            SUPPORTED.set(false);
        }
    }

    static boolean isSupported() {
        return SUPPORTED.get();
    }

    static void setSupported(boolean supported) {
        SUPPORTED.set(supported);
    }

    /**
     * Whether two trace contexts name the same span.
     */
    static boolean sameSpan(Map<String, String> context, Map<String, String> otherContext) {
        String traceParent = context.get(SolaceJmsTracingUtil.TRACEPARENT);
        String otherTraceParent = otherContext.get(SolaceJmsTracingUtil.TRACEPARENT);
        if (traceParent == null || otherTraceParent == null) {
            return false;
        }
        String[] ids = traceParent.split("-");
        String[] otherIds = otherTraceParent.split("-");
        return ids.length > 2 && otherIds.length > 2 && ids[1].equals(otherIds[1]) && ids[2].equals(otherIds[2]);
    }
}
