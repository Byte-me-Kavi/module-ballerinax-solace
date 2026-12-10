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

package io.ballerina.lib.solace.observability;

import io.ballerina.runtime.api.values.BObject;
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

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToDoubleFunction;

/**
 * Test support: a metric registry that keeps its values in memory, so tests read the {@code event_*} counters the
 * connector records, and stand-ins for Ballerina objects and JCSMP interfaces.
 */
public final class ObservabilityTestSupport {

    private static boolean registryInstalled;

    private ObservabilityTestSupport() {
    }

    /**
     * Turns metrics on with a fresh in-memory registry. The runtime lets the default registry be set once per JVM,
     * so it is installed once and its values are reset here.
     */
    public static synchronized void enableMetrics() {
        if (!registryInstalled) {
            DefaultMetricRegistry.setInstance(new MetricRegistry(new RecordingProvider()));
            registryInstalled = true;
        }
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof RecordingCounter counter) {
                counter.reset();
            } else if (metric instanceof RecordingGauge gauge) {
                gauge.setValue(0);
            }
        }
        SolaceEventMetricsUtil.setMetricsEnabledCheck(() -> true);
    }

    /**
     * Restores the runtime's own metrics setting.
     */
    public static void disableMetrics() {
        SolaceEventMetricsUtil.setMetricsEnabledCheck(ObserveUtils::isMetricsEnabled);
    }

    /**
     * The {@code event_total} settled count for an outcome and reason.
     */
    public static long settled(String outcome, String reason) {
        long total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Counter counter && SolaceEventConstants.METRIC_EVENTS[0].equals(name(metric))
                    && SolaceEventConstants.STAGE_SETTLED.equals(tag(metric, SolaceEventConstants.TAG_EVENT_STAGE))
                    && outcome.equals(tag(metric, SolaceEventConstants.TAG_EVENT_OUTCOME))
                    && reason.equals(tag(metric, SolaceEventConstants.TAG_EVENT_OUTCOME_REASON))) {
                total += counter.getValue();
            }
        }
        return total;
    }

    /**
     * The sum of the {@code event_inprogress} gauges.
     */
    public static double inflight() {
        double total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Gauge gauge && SolaceEventConstants.METRIC_INPROGRESS[0].equals(name(metric))) {
                total += gauge.getValue();
            }
        }
        return total;
    }

    /**
     * The sum of the {@code event_inprogress} gauges of one kind: {@code buffered} or {@code inflight}.
     */
    public static double inProgress(String kind) {
        double total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Gauge gauge && SolaceEventConstants.METRIC_INPROGRESS[0].equals(name(metric))
                    && kind.equals(tag(metric, SolaceEventConstants.TAG_INPROGRESS_KIND))) {
                total += gauge.getValue();
            }
        }
        return total;
    }

    /**
     * How many {@code event_internal_operation_duration_seconds} series of an operation type were recorded since
     * the last reset: a reset sets every gauge to 0, and a recorded duration is above 0.
     */
    public static long internalOperations(String operationType) {
        long total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Gauge gauge
                    && SolaceEventConstants.METRIC_INTERNAL_OPERATION_DURATION[0].equals(name(metric))
                    && operationType.equals(tag(metric, SolaceEventConstants.TAG_OPERATION_TYPE))
                    && gauge.getValue() > 0) {
                total++;
            }
        }
        return total;
    }

    /**
     * A Ballerina object that keeps native data, as the connector's clients, listeners and Callers do.
     */
    public static BObject nativeDataObject() {
        Map<String, Object> nativeData = new ConcurrentHashMap<>();
        return stub(BObject.class, (proxy, method, args) -> switch (method.getName()) {
            case "addNativeData" -> {
                if (args[1] == null) {
                    nativeData.remove((String) args[0]);
                } else {
                    nativeData.put((String) args[0], args[1]);
                }
                yield null;
            }
            case "getNativeData" -> args != null && args.length == 1 ? nativeData.get((String) args[0]) : null;
            default -> defaultValue(method.getReturnType());
        });
    }

    /**
     * A stand-in for an interface: the handler answers the calls a test cares about.
     */
    public static <T> T stub(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(ObservabilityTestSupport.class.getClassLoader(),
                new Class<?>[]{type}, handler));
    }

    /**
     * The value a stubbed method returns when the test does not care: zero, false or null.
     */
    public static Object defaultValue(Class<?> type) {
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == double.class) {
            return 0.0;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }

    private static String name(Metric metric) {
        return metric.getId().getName();
    }

    private static String tag(Metric metric, String key) {
        for (Tag tag : metric.getId().getTags()) {
            if (tag.getKey().equals(key)) {
                return tag.getValue();
            }
        }
        return null;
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
