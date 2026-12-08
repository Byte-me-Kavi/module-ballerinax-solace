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

import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.lib.solace.common.CommonUtils;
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
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.ToDoubleFunction;

import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * Checks the recorded {@code event_*} counters, with a test registry in place of the configured metrics provider, for
 * the orderings a listener stop can meet a settlement in, and for sends recorded while a commit or rollback waits for
 * the transaction's lock.
 */
public class SolaceEventMetricsTest {

    // The runtime lets the default registry be set once per JVM, so it is set once and its values reset per test
    @BeforeClass
    public void installRegistry() {
        DefaultMetricRegistry.setInstance(new MetricRegistry(new RecordingProvider()));
    }

    @BeforeMethod
    public void enableMetrics() {
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof RecordingCounter counter) {
                counter.reset();
            } else if (metric instanceof RecordingGauge gauge) {
                gauge.setValue(0);
            }
        }
        SolaceEventMetricsUtil.setMetricsEnabledCheck(() -> true);
    }

    @AfterMethod(alwaysRun = true)
    public void restoreMetrics() {
        SolaceEventMetricsUtil.setMetricsEnabledCheck(ObserveUtils::isMetricsEnabled);
    }

    private static SolaceEventObserver listenerService() {
        return new SolaceEventObserver(true, SolaceEventConstants.TYPE_LISTENER, "tcp://broker:55555", "orders",
                SolaceEventConstants.DESTINATION_KIND_QUEUE, null, SolaceEventObserver.Settlement.EXPLICIT);
    }

    private static XMLMessage message() {
        return JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
    }

    // An immediate stop, or an interrupted graceful stop, closes the receiver while onMessage is still running. The
    // handler started its AUTO_ACK before the receiver closed, and the ack succeeded.
    @Test
    public void testStopWhileTheAckRunsCountsTheAckOnly() {
        SolaceEventObserver observer = listenerService();
        XMLMessage message = message();
        observer.received(message);
        observer.settling(message);
        observer.closed();
        observer.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(), null);

        assertEquals(settled(SolaceEventConstants.OUTCOME_ACCEPTED, NONE), 1);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, NONE), 0);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, SolaceEventConstants.REASON_ACK_FAILED), 0);
        assertEquals(inflight(), 0.0);
    }

    // The receiver closed before the handler acked: the ack on the closed flow fails, and the message goes back to
    // the broker. The release recorded when the receiver closed is its only outcome.
    @Test
    public void testAckAfterTheReceiverClosedCountsTheReleaseOnly() {
        SolaceEventObserver observer = listenerService();
        XMLMessage message = message();
        observer.received(message);
        observer.closed();
        observer.settling(message);
        observer.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(),
                new JCSMPException("flow closed"));

        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, NONE), 1);
        assertEquals(settled(SolaceEventConstants.OUTCOME_ACCEPTED, NONE), 0);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, SolaceEventConstants.REASON_ACK_FAILED), 0);
        assertEquals(inflight(), 0.0);
    }

    // The ack started before the receiver closed but failed: the message stays with the broker, counted once.
    @Test
    public void testFailedAckDuringTheStopCountsOneRelease() {
        SolaceEventObserver observer = listenerService();
        XMLMessage message = message();
        observer.received(message);
        observer.settling(message);
        observer.closed();
        observer.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(),
                new JCSMPException("flow closed"));

        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, SolaceEventConstants.REASON_ACK_FAILED), 1);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, NONE), 0);
        assertEquals(settled(SolaceEventConstants.OUTCOME_ACCEPTED, NONE), 0);
        assertEquals(inflight(), 0.0);
    }

    @Test
    public void testCommitIncludesASendRecordedUnderTheSameLock() throws Exception {
        SolaceTransactionTrace.Ended ended = endWhileASendHoldsTheLock();
        assertEquals(ended.operations(), 1, "the commit must include the send that held the lock");
    }

    @Test
    public void testRollbackIncludesASendRecordedUnderTheSameLock() throws Exception {
        SolaceTransactionTrace.Ended ended = endWhileASendHoldsTheLock();
        SolaceTransactionTrace.finish(ended, null, false, false);
        assertEquals(ended.operations(), 1, "the rollback must include the send that held the lock");
    }

    // A send holds the lock between the broker call and recording it while the commit or rollback waits for the lock
    private static SolaceTransactionTrace.Ended endWhileASendHoldsTheLock() throws Exception {
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        ReentrantLock lock = new ReentrantLock();
        CountDownLatch sendStarted = new CountDownLatch(1);
        AtomicReference<Exception> senderFailure = new AtomicReference<>();
        Thread sender = new Thread(() -> {
            try {
                CommonUtils.serialized(lock, (CommonUtils.RunnableWithException) () -> {
                    sendStarted.countDown();
                    Thread.sleep(200);
                    transaction.published(Map.of("traceparent", "00-a-b-01"));
                }).run();
            } catch (Exception e) {
                senderFailure.set(e);
            }
        });
        sender.start();
        assertTrue(sendStarted.await(5, TimeUnit.SECONDS));
        SolaceTransactionTrace.Pending pending = new SolaceTransactionTrace.Pending();
        CommonUtils.serialized(lock, transaction.ending(pending, () -> { })).run();
        sender.join();
        assertNull(senderFailure.get());
        assertEquals(transaction.end().operations(), 0, "the send must not leak into the next transaction");
        return pending.ended();
    }

    private static long settled(String outcome, String reason) {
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

    private static double inflight() {
        double total = 0;
        for (Metric metric : DefaultMetricRegistry.getInstance().getAllMetrics()) {
            if (metric instanceof Gauge gauge && SolaceEventConstants.METRIC_INPROGRESS[0].equals(name(metric))) {
                total += gauge.getValue();
            }
        }
        return total;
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

    /**
     * A metric provider whose counters and gauges keep their values in memory.
     */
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
