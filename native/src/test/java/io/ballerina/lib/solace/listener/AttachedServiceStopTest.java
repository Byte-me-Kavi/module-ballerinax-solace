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

package io.ballerina.lib.solace.listener;

import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.lib.solace.observability.ObservabilityTestSupport;
import io.ballerina.lib.solace.observability.SolaceEventConstants;
import io.ballerina.lib.solace.observability.SolaceEventObserver;
import io.ballerina.runtime.api.values.BObject;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.lang.reflect.Field;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.defaultValue;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.inflight;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.settled;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.stub;
import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * Drives a listener service's stop paths, with a stand-in for the JCSMP flow, and checks the {@code event_*}
 * counters: each message gets exactly one settled outcome however a stop meets its settlement.
 */
public class AttachedServiceStopTest {

    private static final String URL = "tcp://broker:55555";
    private static final long WAIT_SECONDS = 5;

    private SolaceEventObserver service;
    private SolaceMessageListener listener;

    @BeforeMethod
    public void setUp() {
        ObservabilityTestSupport.enableMetrics();
        BObject caller = ObservabilityTestSupport.nativeDataObject();
        service = SolaceEventObserver.forListener(URL).forService("orders",
                SolaceEventConstants.DESTINATION_KIND_QUEUE, null, SolaceEventObserver.Settlement.EXPLICIT);
        service.shareWith(caller);
        listener = new SolaceMessageListener(null, null, caller, true, true, URL, "default", "orders",
                SolaceEventConstants.DESTINATION_KIND_QUEUE);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        ObservabilityTestSupport.disableMetrics();
    }

    private static XMLMessage message() {
        return JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
    }

    // A second immediateStop arrives while the first is still closing the flow, and the in-flight handler then acks
    // on the flow, which is still open. The second stop must not count the message as released.
    @Test
    public void testConcurrentImmediateStopsKeepAnAckMadeBeforeTheFlowCloses() throws Exception {
        CountDownLatch closeStarted = new CountDownLatch(1);
        CountDownLatch closeMayFinish = new CountDownLatch(1);
        FlowReceiver flow = stub(FlowReceiver.class, (proxy, method, args) -> {
            if (method.getName().equals("close")) {
                closeStarted.countDown();
                closeMayFinish.await(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            return defaultValue(method.getReturnType());
        });
        AttachedService attached = AttachedService.forFlow("QUEUE", flow, listener);
        XMLMessage message = message();
        service.received(message);

        AtomicReference<Exception> firstFailure = new AtomicReference<>();
        Thread firstStop = new Thread(() -> {
            try {
                attached.close(false);
            } catch (Exception e) {
                firstFailure.set(e);
            }
        });
        firstStop.start();
        assertTrue(closeStarted.await(WAIT_SECONDS, TimeUnit.SECONDS));

        attached.close(false);
        service.settling(message);
        service.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(), null);

        closeMayFinish.countDown();
        firstStop.join();
        assertNull(firstFailure.get());
        assertEquals(settled(SolaceEventConstants.OUTCOME_ACCEPTED, NONE), 1);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, NONE), 0);
        assertEquals(inflight(), 0.0);
    }

    // A graceful stop waits for the in-flight handler and is interrupted. The handler had started its ack, which
    // succeeds after the stop, so it keeps its outcome; a message nobody was settling goes back to the broker.
    @Test
    public void testInterruptedGracefulStopCountsEachMessageOnce() throws Exception {
        AtomicBoolean flowClosed = new AtomicBoolean();
        FlowReceiver flow = stub(FlowReceiver.class, (proxy, method, args) -> {
            if (method.getName().equals("close")) {
                flowClosed.set(true);
            }
            return defaultValue(method.getReturnType());
        });
        AttachedService attached = AttachedService.forFlow("QUEUE", flow, listener);
        XMLMessage acking = message();
        XMLMessage waiting = message();
        service.received(acking);
        service.received(waiting);

        // The handler runs on the listener's dispatcher, as onMessage does, and holds it until it may finish its ack
        CountDownLatch ackStarted = new CountDownLatch(1);
        CountDownLatch ackMayFinish = new CountDownLatch(1);
        dispatcher(listener).execute(() -> {
            service.settling(acking);
            ackStarted.countDown();
            try {
                ackMayFinish.await(WAIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            service.autoSettled(acking, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(), null);
        });
        assertTrue(ackStarted.await(WAIT_SECONDS, TimeUnit.SECONDS));

        AtomicReference<Exception> stopFailure = new AtomicReference<>();
        Thread gracefulStop = new Thread(() -> {
            try {
                attached.close(true);
            } catch (Exception e) {
                stopFailure.set(e);
            }
        });
        gracefulStop.start();
        awaitWaiting(gracefulStop);
        gracefulStop.interrupt();
        gracefulStop.join();
        assertTrue(stopFailure.get() instanceof IllegalStateException, "the graceful stop must be interrupted");
        assertTrue(flowClosed.get());

        ackMayFinish.countDown();
        assertTrue(dispatcher(listener).awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(settled(SolaceEventConstants.OUTCOME_ACCEPTED, NONE), 1);
        assertEquals(settled(SolaceEventConstants.OUTCOME_RELEASED, NONE), 1);
        assertEquals(inflight(), 0.0);
    }

    private static ExecutorService dispatcher(SolaceMessageListener listener) throws ReflectiveOperationException {
        Field field = SolaceMessageListener.class.getDeclaredField("dispatcher");
        field.setAccessible(true);
        return (ExecutorService) field.get(listener);
    }

    private static void awaitWaiting(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (thread.getState() != Thread.State.TIMED_WAITING && thread.getState() != Thread.State.WAITING) {
            assertTrue(System.nanoTime() < deadline, "the graceful stop did not start waiting");
            Thread.sleep(10);
        }
    }
}
