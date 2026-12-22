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

import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.Gauge;
import io.ballerina.runtime.observability.metrics.MetricId;
import io.ballerina.runtime.observability.metrics.StatisticConfig;

import java.net.InetAddress;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants.NONE;

/**
 * Reports the {@code event_*} metrics. Every method returns at once when metrics are disabled and never throws.
 */
final class SolaceJmsMetricsUtil {

    private static final Logger LOGGER = Logger.getLogger(SolaceJmsMetricsUtil.class.getName());

    private static final StatisticConfig DURATION_STATISTIC_CONFIG = StatisticConfig.builder()
            .percentiles(0.5, 0.75, 0.9, 0.95, 0.99)
            .expiry(Duration.ofMinutes(5))
            .buckets(10)
            .build();
    // A gauge built with no statistic config is emitted as one series; the default config emits twelve
    private static final StatisticConfig[] NO_STATISTICS = new StatisticConfig[0];

    // The runtime reads metricsEnabled once from the configuration; tests replace this check to read real counters
    private static volatile BooleanSupplier metricsEnabledCheck = ObserveUtils::isMetricsEnabled;

    private SolaceJmsMetricsUtil() {
    }

    // Resolved once, on first use
    private static final class HostHolder {
        private static final String HOST = resolve();

        private static String resolve() {
            try {
                return InetAddress.getLocalHost().getHostName();
            } catch (Exception e) {
                return null;
            }
        }
    }

    static boolean metricsEnabled() {
        return metricsEnabledCheck.getAsBoolean();
    }

    static void setMetricsEnabledCheck(BooleanSupplier check) {
        metricsEnabledCheck = check;
    }

    /**
     * Returns the local host name, or {@code null} when it cannot be resolved.
     */
    static String getHost() {
        return HostHolder.HOST;
    }

    // event_total carries every key at every stage, with none where a key does not apply
    static void reportEventStage(SolaceJmsEventObserverContext context, String stage, String outcome, String reason,
                                 String handlerName, long count) {
        if (!metricsEnabled() || count <= 0) {
            return;
        }
        try {
            context.addTag(SolaceJmsObservabilityConstants.TAG_EVENT_STAGE, stage);
            context.addTag(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME, outcome);
            context.addTag(SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME_REASON, reason);
            context.addTag(SolaceJmsObservabilityConstants.TAG_HANDLER_NAME, handlerName);
            context.addTag(SolaceJmsObservabilityConstants.TAG_EVENT_TYPE,
                    SolaceJmsObservabilityConstants.EVENT_TYPE_MESSAGE);
            context.addTag(SolaceJmsObservabilityConstants.TAG_EVENT_BACKFILL, NONE);
            DefaultMetricRegistry.getInstance().counter(new MetricId(SolaceJmsObservabilityConstants.METRIC_EVENTS,
                    SolaceJmsObservabilityConstants.METRIC_EVENTS_DESC, context.getAllTags())).increment(count);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report the event stage metric", t);
        }
    }

    static void reportBytesTransferred(SolaceJmsEventObserverContext context, String direction, long bytes) {
        if (!metricsEnabled() || bytes <= 0) {
            return;
        }
        try {
            context.addTag(SolaceJmsObservabilityConstants.TAG_DIRECTION, direction);
            DefaultMetricRegistry.getInstance().counter(new MetricId(
                    SolaceJmsObservabilityConstants.METRIC_BYTES_TRANSFERRED,
                    SolaceJmsObservabilityConstants.METRIC_BYTES_TRANSFERRED_DESC,
                    context.getAllTags())).increment(bytes);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report the bytes transferred metric", t);
        }
    }

    static void reportDatabindingDuration(SolaceJmsEventObserverContext context, String handlerName,
                                          String errorType, double durationSecs) {
        if (!metricsEnabled()) {
            return;
        }
        try {
            context.addTag(SolaceJmsObservabilityConstants.TAG_HANDLER_NAME, handlerName);
            context.addTag(SolaceJmsObservabilityConstants.TAG_ERROR_TYPE, errorType);
            DefaultMetricRegistry.getInstance().gauge(new MetricId(
                    SolaceJmsObservabilityConstants.METRIC_DATABINDING_DURATION,
                    SolaceJmsObservabilityConstants.METRIC_DATABINDING_DURATION_DESC,
                    context.getAllTags()), DURATION_STATISTIC_CONFIG).setValue(durationSecs);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report the data binding duration metric", t);
        }
    }

    // A delta of 0 registers the series, so a liveness check reads 0 instead of no data
    static void reportLinksActive(SolaceJmsEventObserverContext context, int delta) {
        if (!metricsEnabled()) {
            return;
        }
        try {
            context.addTag(SolaceJmsObservabilityConstants.TAG_LINK_KIND,
                    SolaceJmsObservabilityConstants.LINK_CONNECTION);
            // A connection is to the broker, not to one queue or topic
            context.addTag(SolaceJmsObservabilityConstants.TAG_DESTINATION_TEMPLATE, NONE);
            Gauge gauge = DefaultMetricRegistry.getInstance().gauge(new MetricId(
                    SolaceJmsObservabilityConstants.METRIC_LINKS_ACTIVE,
                    SolaceJmsObservabilityConstants.METRIC_LINKS_ACTIVE_DESC, context.getAllTags()), NO_STATISTICS);
            if (delta != 0) {
                gauge.increment(delta);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report the links active metric", t);
        }
    }

    static void reportInProgress(SolaceJmsEventObserverContext context, String inprogressKind, long delta) {
        if (!metricsEnabled() || delta == 0) {
            return;
        }
        try {
            context.addTag(SolaceJmsObservabilityConstants.TAG_INPROGRESS_KIND, inprogressKind);
            DefaultMetricRegistry.getInstance().gauge(new MetricId(SolaceJmsObservabilityConstants.METRIC_INPROGRESS,
                    SolaceJmsObservabilityConstants.METRIC_INPROGRESS_DESC, context.getAllTags()), NO_STATISTICS)
                    .increment(delta);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to report the in-progress metric", t);
        }
    }
}
