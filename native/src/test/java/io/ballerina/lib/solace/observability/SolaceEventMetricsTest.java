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
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.inflight;
import static io.ballerina.lib.solace.observability.ObservabilityTestSupport.settled;
import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;
import static org.testng.Assert.assertEquals;

/**
 * Checks the recorded {@code event_*} counters for the orderings in which a close can meet a settlement. The
 * listener's stop paths themselves are driven in {@code AttachedServiceStopTest}.
 */
public class SolaceEventMetricsTest {

    @BeforeMethod
    public void enableMetrics() {
        ObservabilityTestSupport.enableMetrics();
    }

    @AfterMethod(alwaysRun = true)
    public void disableMetrics() {
        ObservabilityTestSupport.disableMetrics();
    }

    private static SolaceEventObserver listenerService() {
        return new SolaceEventObserver(true, SolaceEventConstants.TYPE_LISTENER, "tcp://broker:55555", "orders",
                SolaceEventConstants.DESTINATION_KIND_QUEUE, null, SolaceEventObserver.Settlement.EXPLICIT);
    }

    private static XMLMessage message() {
        return JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
    }

    @Test
    public void testCloseWhileTheAckRunsCountsTheAckOnly() {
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

    @Test
    public void testAckAfterTheCloseCountsTheReleaseOnly() {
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

    @Test
    public void testFailedAckDuringTheCloseCountsOneRelease() {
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
}
