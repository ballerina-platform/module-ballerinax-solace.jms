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
import io.ballerina.runtime.observability.metrics.Counter;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.Gauge;
import io.ballerina.runtime.observability.metrics.Metric;
import io.ballerina.runtime.observability.metrics.MetricId;
import io.ballerina.runtime.observability.metrics.MetricRegistry;
import io.ballerina.runtime.observability.metrics.PolledGauge;
import io.ballerina.runtime.observability.metrics.Snapshot;
import io.ballerina.runtime.observability.metrics.StatisticConfig;
import io.ballerina.runtime.observability.metrics.Tag;
import io.ballerina.runtime.observability.metrics.spi.MetricProvider;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToDoubleFunction;

/**
 * Test support: a metric registry that keeps its values in memory, so tests read the {@code event_*} series the
 * connector records, and stand-ins for Ballerina values that keep native data.
 */
final class ObservabilityTestSupport {

    private static boolean registryInstalled;

    private ObservabilityTestSupport() {
    }

    /**
     * Turns metrics on and resets the in-memory registry. The runtime lets the default registry be set once per JVM.
     */
    static synchronized void enableMetrics() {
        if (!registryInstalled) {
            DefaultMetricRegistry.setInstance(new MetricRegistry(new RecordingProvider()));
            registryInstalled = true;
        }
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Counter counter) {
                counter.reset();
            } else if (metric instanceof Gauge gauge) {
                gauge.setValue(0);
            }
        }
        SolaceJmsMetricsUtil.setMetricsEnabledCheck(() -> true);
    }

    /**
     * Restores the runtime's own metrics setting, which is off in unit tests.
     */
    static void disableMetrics() {
        SolaceJmsMetricsUtil.setMetricsEnabledCheck(ObserveUtils::isMetricsEnabled);
    }

    static long events(String stage, String outcome, String reason) {
        return (long) sum(SolaceJmsObservabilityConstants.METRIC_EVENTS,
                Map.of(SolaceJmsObservabilityConstants.TAG_EVENT_STAGE, stage,
                        SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME, outcome,
                        SolaceJmsObservabilityConstants.TAG_EVENT_OUTCOME_REASON, reason));
    }

    static long events(String stage) {
        return (long) sum(SolaceJmsObservabilityConstants.METRIC_EVENTS,
                Map.of(SolaceJmsObservabilityConstants.TAG_EVENT_STAGE, stage));
    }

    static double inflight() {
        return sum(SolaceJmsObservabilityConstants.METRIC_INPROGRESS, Map.of());
    }

    static double links() {
        return sum(SolaceJmsObservabilityConstants.METRIC_LINKS_ACTIVE, Map.of());
    }

    static double bytes(String direction) {
        return sum(SolaceJmsObservabilityConstants.METRIC_BYTES_TRANSFERRED,
                Map.of(SolaceJmsObservabilityConstants.TAG_DIRECTION, direction));
    }

    private static double sum(String name, Map<String, String> tags) {
        double total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric.getId().getName().equals(name) && hasTags(metric, tags)) {
                total += metric instanceof Counter counter ? counter.getValue() : ((Gauge) metric).getValue();
            }
        }
        return total;
    }

    private static boolean hasTags(Metric metric, Map<String, String> tags) {
        long matching = metric.getId().getTags().stream()
                .filter(tag -> tag.getValue().equals(tags.get(tag.getKey()))).map(Tag::getKey).distinct().count();
        return matching == tags.size();
    }

    /**
     * A Ballerina object or record that keeps native data and nothing else.
     */
    static <T> T withNativeData(Class<T> type) {
        Map<String, Object> nativeData = new ConcurrentHashMap<>();
        return type.cast(Proxy.newProxyInstance(ObservabilityTestSupport.class.getClassLoader(),
                new Class<?>[]{type}, (proxy, method, args) -> switch (method.getName()) {
                    case "addNativeData" -> {
                        nativeData.put((String) args[0], args[1]);
                        yield null;
                    }
                    case "getNativeData" -> nativeData.get((String) args[0]);
                    default -> throw new UnsupportedOperationException(method.getName());
                }));
    }

    private static final class RecordingProvider implements MetricProvider {

        @Override
        public String getName() {
            return "recording";
        }

        @Override
        public void init() {
        }

        @Override
        public Counter newCounter(MetricId metricId) {
            return new RecordingCounter(metricId);
        }

        @Override
        public Gauge newGauge(MetricId metricId, StatisticConfig... statisticConfigs) {
            return new RecordingGauge(metricId, statisticConfigs);
        }

        @Override
        public <T> PolledGauge newPolledGauge(MetricId metricId, T obj, ToDoubleFunction<T> toDoubleFunction) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class RecordingCounter implements Counter {

        private final MetricId id;
        private final AtomicLong value = new AtomicLong();

        RecordingCounter(MetricId id) {
            this.id = id;
        }

        @Override
        public MetricId getId() {
            return id;
        }

        @Override
        public void reset() {
            value.set(0);
        }

        @Override
        public void increment(long amount) {
            value.addAndGet(amount);
        }

        @Override
        public long getValue() {
            return value.get();
        }

        @Override
        public long getValueThenReset() {
            return value.getAndSet(0);
        }
    }

    private static final class RecordingGauge implements Gauge {

        private final MetricId id;
        private final StatisticConfig[] statisticConfigs;
        private double value;
        private long count;
        private double sum;

        RecordingGauge(MetricId id, StatisticConfig[] statisticConfigs) {
            this.id = id;
            this.statisticConfigs = statisticConfigs;
        }

        @Override
        public MetricId getId() {
            return id;
        }

        @Override
        public synchronized void increment(double amount) {
            setValue(value + amount);
        }

        @Override
        public synchronized void decrement(double amount) {
            setValue(value - amount);
        }

        @Override
        public synchronized void setValue(double newValue) {
            value = newValue;
            count++;
            sum += newValue;
        }

        @Override
        public synchronized double getValue() {
            return value;
        }

        @Override
        public synchronized long getCount() {
            return count;
        }

        @Override
        public synchronized double getSum() {
            return sum;
        }

        @Override
        public Snapshot[] getSnapshots() {
            return new Snapshot[0];
        }

        @Override
        public StatisticConfig[] getStatisticsConfig() {
            return statisticConfigs;
        }
    }
}
