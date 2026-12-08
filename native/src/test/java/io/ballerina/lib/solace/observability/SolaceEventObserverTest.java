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

import com.solacesystems.jcsmp.BytesMessage;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPFlowTransportException;
import com.solacesystems.jcsmp.JCSMPTransportException;
import com.solacesystems.jcsmp.StaleSessionException;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.transaction.RollbackException;
import com.solacesystems.jcsmp.transaction.TransactionResultUnknownException;
import io.ballerina.lib.solace.common.CommonUtils;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

/**
 * Tests the pure logic of the {@code event_*} observability: server parsing, destination templates, payload size,
 * link judgement, in-flight bookkeeping per settlement mode, transactions and span identity.
 */
public class SolaceEventObserverTest {

    private static final String URL = "tcp://broker.example.com:55555";

    private static SolaceEventObserver observer(SolaceEventObserver.Settlement settlement) {
        return new SolaceEventObserver(true, SolaceEventConstants.TYPE_CLIENT, URL, "orders",
                SolaceEventConstants.DESTINATION_KIND_QUEUE, null, settlement);
    }

    private static XMLMessage message() {
        return JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
    }

    @Test
    public void testParseServer() {
        assertServer("tcp://Broker.Example.com:55555", "broker.example.com", "55555");
        assertServer("tcps://broker", "broker", "55443");
        assertServer("broker", "broker", "55555");
        assertServer("broker:1234", "broker", "1234");
        assertServer("ws://broker", "broker", "80");
        assertServer("wss://broker", "broker", "443");
        assertServer("tcp://primary:55554,tcp://backup:55555", "primary", "55554");
        assertServer("tcp://[::1]:55554", "::1", "55554");
        assertServer("[fe80::1]", "fe80::1", "55555");
        assertServer(null, NONE, NONE);
        assertServer("  ", NONE, NONE);
    }

    @Test
    public void testParseServerDropsCredentials() {
        assertServer("tcp://admin:secret@broker:55555", "broker", "55555");
        String[] server = SolaceEventObserver.parseServer("tcps://user@broker");
        assertFalse(String.join(":", server).contains("user"));
    }

    private static void assertServer(String url, String host, String port) {
        String[] server = SolaceEventObserver.parseServer(url);
        assertEquals(server[0], host, url);
        assertEquals(server[1], port, url);
    }

    @Test
    public void testDestinationTemplate() {
        assertEquals(SolaceEventObserver.destinationTemplate("orders/created"), "orders/created");
        assertEquals(SolaceEventObserver.destinationTemplate("#P2P/QTMP/v:router/5f2a-41c0"), "#P2P/QTMP/*");
        assertEquals(SolaceEventObserver.destinationTemplate("#P2P/v:router/reply-1"), "#P2P/*");
        assertEquals(SolaceEventObserver.destinationTemplate(null), NONE);
        assertEquals(SolaceEventObserver.destinationTemplate(""), NONE);
        assertEquals(SolaceEventObserver.destinationTemplate(SolaceObservabilityConstants.UNKNOWN), NONE);
    }

    @Test
    public void testPayloadSizeOfTextIsItsUtf8Bytes() {
        TextMessage message = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
        message.setText("héllo");
        // The SDT encoding JCSMP adds around the text is not counted, so both sides measure the same size
        assertEquals(SolaceEventObserver.payloadSize(message), 6);
    }

    @Test
    public void testPayloadSizeOfBytesIsItsContent() {
        BytesMessage message = JCSMPFactory.onlyInstance().createMessage(BytesMessage.class);
        message.setData(new byte[]{1, 2, 3, 4, 5});
        assertEquals(SolaceEventObserver.payloadSize(message), 5);
        assertEquals(SolaceEventObserver.payloadSize(null), 0);
    }

    @Test
    public void testBrokerUnreachable() {
        assertTrue(SolaceEventObserver.isBrokerUnreachable(new JCSMPTransportException("connection lost")));
        assertTrue(SolaceEventObserver.isBrokerUnreachable(
                new RuntimeException(new JCSMPTransportException("connection lost"))));
        assertTrue(SolaceEventObserver.isBrokerUnreachable(
                new StaleSessionException("stale", new JCSMPException("down"))));
        // One flow unbound, not the session; an error answer proves the broker was reachable
        assertFalse(SolaceEventObserver.isBrokerUnreachable(new JCSMPFlowTransportException("flow down")));
        assertFalse(SolaceEventObserver.isBrokerUnreachable(new JCSMPException("rejected")));
        assertFalse(SolaceEventObserver.isBrokerUnreachable(null));
    }

    @Test
    public void testErrorType() {
        assertEquals(SolaceEventObserver.errorType(null), NONE);
        assertEquals(SolaceEventObserver.errorType(new JCSMPTransportException("x")), "JCSMPTransportException");
    }

    @Test
    public void testExplicitSettlementTracksInflight() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        XMLMessage first = message();
        XMLMessage second = message();
        observer.received(first);
        observer.received(second);
        observer.received(first);
        assertEquals(observer.inflight(), 2);

        observer.settled(first, SolaceEventConstants.OUTCOME_ACCEPTED, null);
        assertEquals(observer.inflight(), 1);
        // A failed settlement leaves the message with the broker, which delivers it again
        observer.settled(second, SolaceEventConstants.OUTCOME_ACCEPTED, new JCSMPException("ack failed"));
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testAutoSettledAndUndeliveredLeaveFlight() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        XMLMessage handled = message();
        XMLMessage unreadable = message();
        observer.received(handled);
        observer.received(unreadable);
        observer.autoSettled(handled, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(), null);
        observer.undelivered(unreadable, SolaceEventConstants.OUTCOME_REJECTED, null);
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testOtherModesTrackNothing() {
        SolaceEventObserver onDelivery = observer(SolaceEventObserver.Settlement.ON_DELIVERY);
        SolaceEventObserver direct = observer(SolaceEventObserver.Settlement.NONE);
        onDelivery.received(message());
        direct.received(message());
        assertEquals(onDelivery.inflight(), 0);
        assertEquals(direct.inflight(), 0);
    }

    @Test
    public void testCloseReleasesAndStopsTracking() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        observer.received(message());
        observer.received(message());
        observer.closed();
        assertEquals(observer.inflight(), 0);
        observer.received(message());
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testTrackingIsBounded() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        for (int i = 0; i <= SolaceEventConstants.MAX_TRACKED_MESSAGES; i++) {
            observer.track(message());
        }
        assertEquals(observer.inflight(), SolaceEventConstants.MAX_TRACKED_MESSAGES);
    }

    @Test
    public void testTransactionSettlesItsMessages() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.TRANSACTED);
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        XMLMessage first = message();
        XMLMessage second = message();
        observer.received(first);
        observer.received(second);
        transaction.received(observer, first, Map.of("traceparent", "00-a-b-01"));
        transaction.received(observer, second, null);
        transaction.published(Map.of("traceparent", "00-a-c-01"));
        // An application ack does not settle a message in a transaction
        observer.settled(first, SolaceEventConstants.OUTCOME_ACCEPTED, null);
        assertEquals(observer.inflight(), 2);

        SolaceTransactionTrace.Ended ended = transaction.end();
        assertEquals(ended.operations(), 3);
        assertEquals(ended.spanSources().size(), 2);
        ended.settle(SolaceEventConstants.OUTCOME_ACCEPTED, NONE);
        assertEquals(observer.inflight(), 0);
        assertEquals(transaction.end().operations(), 0);
    }

    @Test
    public void testCommitWithUnknownResultSettlesNothing() throws Exception {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.TRANSACTED);
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        XMLMessage message = message();
        observer.received(message);
        transaction.received(observer, message, null);

        SolaceTransactionTrace.Ended ended = transaction.end();
        assertThrows(TransactionResultUnknownException.class, () -> SolaceTransactionTrace.capturing(ended, () -> {
            throw new TransactionResultUnknownException("connection lost during commit");
        }).run());
        assertTrue(ended.resultUnknown());
        SolaceTransactionTrace.finish(ended, null, true, true);
        // The message leaves the in-flight count, with no outcome counted for it
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testCommitRolledBackIsAKnownResult() throws Exception {
        SolaceTransactionTrace.Ended ended = new SolaceTransactionTrace().end();
        assertThrows(RollbackException.class, () -> SolaceTransactionTrace.capturing(ended, () -> {
            throw new RollbackException("rolled back by the broker");
        }).run());
        assertFalse(ended.resultUnknown());
        SolaceTransactionTrace.Ended succeeded = new SolaceTransactionTrace().end();
        SolaceTransactionTrace.capturing(succeeded, () -> { }).run();
        assertFalse(succeeded.resultUnknown());
    }

    @Test
    public void testStopDuringASettlementKeepsItsOutcome() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        XMLMessage message = message();
        observer.received(message);
        // The ack has started (and may have succeeded) when an immediate or interrupted graceful stop runs
        observer.settling(message);
        assertEquals(observer.closed(), 0, "a message being settled must not be released by the stop");
        assertEquals(observer.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(),
                null), SolaceEventConstants.OUTCOME_ACCEPTED);
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testStopBeforeASettlementReleasesTheMessageOnce() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        XMLMessage message = message();
        observer.received(message);
        assertEquals(observer.closed(), 1, "an unsettled message is released by the stop");
        // A settlement that only starts after the stop adds no second outcome
        observer.settling(message);
        assertNull(observer.autoSettled(message, SolaceEventConstants.OUTCOME_ACCEPTED, NONE, System.nanoTime(),
                null));
        assertNull(observer.settled(message, SolaceEventConstants.OUTCOME_ACCEPTED, null));
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testCancelledSettlementStillRecordsAnOutcome() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.EXPLICIT);
        XMLMessage acked = message();
        XMLMessage interrupted = message();
        observer.received(acked);
        observer.received(interrupted);
        observer.settling(acked);
        observer.settling(interrupted);
        observer.settledOnCancel(acked, SolaceEventConstants.OUTCOME_ACCEPTED, true, null, new RuntimeException());
        observer.settledOnCancel(interrupted, SolaceEventConstants.OUTCOME_ACCEPTED, false, null,
                new RuntimeException());
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testSettlingIsOnlyForExplicitSettlement() {
        SolaceEventObserver observer = observer(SolaceEventObserver.Settlement.TRANSACTED);
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        XMLMessage message = message();
        observer.received(message);
        transaction.received(observer, message, null);
        // An ack on a transacted consumer does not take the message away from its commit
        observer.settling(message);
        transaction.end().settle(SolaceEventConstants.OUTCOME_ACCEPTED, NONE);
        assertEquals(observer.inflight(), 0);
    }

    @Test
    public void testCommitIncludesASendRecordedUnderTheSameLock() throws Exception {
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        ReentrantLock lock = new ReentrantLock();
        CountDownLatch sendStarted = new CountDownLatch(1);
        AtomicReference<Exception> senderFailure = new AtomicReference<>();
        // The send holds the lock between the broker call and recording it, while a commit waits for the lock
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
        assertEquals(pending.ended().operations(), 1, "the commit must include the send that held the lock");
        assertEquals(transaction.end().operations(), 0);
    }

    @Test
    public void testTransactionLinksAreCapped() {
        SolaceTransactionTrace transaction = new SolaceTransactionTrace();
        for (int i = 0; i < SolaceEventConstants.MAX_SPAN_LINKS + 5; i++) {
            transaction.published(Map.of("traceparent", "00-a-" + i + "-01"));
        }
        SolaceTransactionTrace.Ended ended = transaction.end();
        assertEquals(ended.operations(), SolaceEventConstants.MAX_SPAN_LINKS + 5);
        assertEquals(ended.spanSources().size(), SolaceEventConstants.MAX_SPAN_LINKS);
    }

    @Test
    public void testServiceObserverSharesTheListenersServer() {
        SolaceEventObserver listener = SolaceEventObserver.forListener("tcps://Broker:55443");
        SolaceEventObserver service = listener.forService("#P2P/QTMP/v:r/x",
                SolaceEventConstants.DESTINATION_KIND_QUEUE, "sub-1", SolaceEventObserver.Settlement.EXPLICIT);
        assertEquals(service.getType(), SolaceEventConstants.TYPE_LISTENER);
        assertEquals(service.getServerAddress(), "broker");
        assertEquals(service.getServerPort(), "55443");
        assertEquals(service.getDestination(), "#P2P/QTMP/*");
        assertEquals(service.getDestinationName(), "#P2P/QTMP/v:r/x");
        assertEquals(service.getConsumerGroup(), "sub-1");
    }

    @Test
    public void testDisabledObserverRecordsNothing() {
        SolaceEventObserver observer = SolaceEventObserver.of(null);
        observer.received(message());
        observer.settled(message(), SolaceEventConstants.OUTCOME_ACCEPTED, null);
        observer.closed();
        assertEquals(observer.inflight(), 0);
        assertEquals(observer.getServerAddress(), NONE);
    }

    @Test
    public void testSameSpan() {
        Map<String, String> span = Map.of("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        Map<String, String> sameSpan = Map.of("traceparent",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00");
        Map<String, String> otherSpan = Map.of("traceparent",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b8-01");
        assertTrue(SolaceSpanLink.sameSpan(span, sameSpan));
        assertFalse(SolaceSpanLink.sameSpan(span, otherSpan));
        assertFalse(SolaceSpanLink.sameSpan(span, Map.of()));
    }

    @Test
    public void testOperationNameWithoutModule() {
        assertEquals(SolaceEventTracingUtil.operationName(SolaceEventConstants.OBJECT_LISTENER,
                SolaceEventConstants.ACTION_ACK), "ballerinax/solace/Listener:ack");
    }
}
