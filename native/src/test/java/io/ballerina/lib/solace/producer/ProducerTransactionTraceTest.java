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

package io.ballerina.lib.solace.producer;

import com.solacesystems.jcsmp.Destination;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.XMLMessageProducer;
import com.solacesystems.jcsmp.transaction.TransactedSession;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.lib.solace.observability.SolaceEventObserver;
import io.ballerina.lib.solace.observability.SolaceTransactionTrace;
import io.ballerina.runtime.api.values.BObject;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.defaultValue;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.nativeDataObject;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.stub;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * Runs a transacted producer's send against its commit or rollback, with the tasks the producer runs under the
 * transacted session's lock and stand-ins for the JCSMP producer and session, and checks the transaction trace.
 */
public class ProducerTransactionTraceTest {

    private static final long WAIT_SECONDS = 5;

    @DataProvider
    public Object[][] endings() {
        return new Object[][]{{"commit"}, {"rollback"}};
    }

    @Test(dataProvider = "endings")
    public void testEndingIncludesASendThatHeldTheLock(String ending) throws Exception {
        BObject producer = nativeDataObject();
        SolaceTransactionTrace.attach(producer);
        SolaceTransactionTrace trace = SolaceTransactionTrace.of(producer);
        SolaceEventObserver observer = SolaceEventObserver.forClient("tcp://broker:55555");
        ReentrantLock txLock = new ReentrantLock(true);

        // The broker send is in progress, holding the lock, when the commit or rollback is called
        CountDownLatch sendStarted = new CountDownLatch(1);
        CountDownLatch sendMayFinish = new CountDownLatch(1);
        XMLMessageProducer xmlProducer = stub(XMLMessageProducer.class, (proxy, method, args) -> {
            if (method.getName().equals("send")) {
                sendStarted.countDown();
                sendMayFinish.await(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            return defaultValue(method.getReturnType());
        });
        AtomicReference<String> brokerCall = new AtomicReference<>();
        TransactedSession txSession = stub(TransactedSession.class, (proxy, method, args) -> {
            if (method.getName().equals("commit") || method.getName().equals("rollback")) {
                brokerCall.set(method.getName());
            }
            return defaultValue(method.getReturnType());
        });
        XMLMessage message = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
        Destination destination = JCSMPFactory.onlyInstance().createQueue("orders");

        AtomicReference<Exception> failure = new AtomicReference<>();
        Thread sender = new Thread(() -> run(CommonUtils.serialized(txLock, ProducerActions.sendTask(observer,
                xmlProducer, message, destination, trace, Map.of("traceparent", "00-a-b-01"))), failure));
        sender.start();
        assertTrue(sendStarted.await(WAIT_SECONDS, TimeUnit.SECONDS));

        SolaceTransactionTrace.Pending pending = new SolaceTransactionTrace.Pending();
        Thread ender = new Thread(() -> run(CommonUtils.serialized(txLock, ProducerActions.endTransactionTask(
                producer, pending, observer, txSession, "commit".equals(ending))), failure));
        ender.start();
        awaitQueued(txLock, ender);

        sendMayFinish.countDown();
        sender.join();
        ender.join();
        assertNull(failure.get());
        assertEquals(brokerCall.get(), ending);
        assertEquals(pending.ended().operations(), 1, "the " + ending + " must include the send that held the lock");
        assertEquals(trace.end().operations(), 0, "the send must not move to the next transaction");
    }

    private static void run(CommonUtils.RunnableWithException task, AtomicReference<Exception> failure) {
        try {
            task.run();
        } catch (Exception e) {
            failure.compareAndSet(null, e);
        }
    }

    // The commit or rollback is waiting for the lock the send holds
    private static void awaitQueued(ReentrantLock lock, Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (!lock.hasQueuedThread(thread)) {
            assertTrue(System.nanoTime() < deadline, "the commit or rollback did not wait for the lock");
            Thread.sleep(10);
        }
    }
}
