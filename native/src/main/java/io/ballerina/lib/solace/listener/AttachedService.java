/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.org).
 *
 *  WSO2 LLC. licenses this file to you under the Apache License,
 *  Version 2.0 (the "License"); you may not use this file except
 *  in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied. See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package io.ballerina.lib.solace.listener;

import com.solacesystems.jcsmp.ClosedFacilityException;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPErrorResponseException;
import com.solacesystems.jcsmp.JCSMPErrorResponseSubcodeEx;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.JCSMPTransportException;
import com.solacesystems.jcsmp.Topic;
import com.solacesystems.jcsmp.XMLMessageConsumer;

import java.util.concurrent.CompletableFuture;
import java.util.logging.Logger;

import static io.ballerina.lib.solace.consumer.ConsumerUtils.SUBSCRIPTION_TYPE_DIRECT_TOPIC;

/**
 * Holds the native JCSMP receiver and lifecycle state for a single service attached to a {@link ListenerActions}
 * listener. A service is backed either by a {@link FlowReceiver} (queue / durable topic endpoint) or an
 * {@link XMLMessageConsumer} (direct topic).
 */
final class AttachedService {

    private static final Logger LOGGER = Logger.getLogger(AttachedService.class.getName());

    private final String subscriptionType;
    private final FlowReceiver flow;
    private final XMLMessageConsumer consumer;
    private final Topic directTopic;
    private final JCSMPSession session;
    private final SolaceMessageListener messageListener;
    private boolean started;
    private CompletableFuture<Void> closing;
    private boolean released;

    private AttachedService(String subscriptionType, FlowReceiver flow, XMLMessageConsumer consumer,
                            Topic directTopic, JCSMPSession session, SolaceMessageListener messageListener) {
        this.subscriptionType = subscriptionType;
        this.flow = flow;
        this.consumer = consumer;
        this.directTopic = directTopic;
        this.session = session;
        this.messageListener = messageListener;
    }

    static AttachedService forFlow(String subscriptionType, FlowReceiver flow,
                                   SolaceMessageListener messageListener) {
        return new AttachedService(subscriptionType, flow, null, null, null, messageListener);
    }

    static AttachedService forDirectTopic(XMLMessageConsumer consumer, Topic directTopic, JCSMPSession session,
                                          SolaceMessageListener messageListener) {
        return new AttachedService(SUBSCRIPTION_TYPE_DIRECT_TOPIC, null, consumer, directTopic, session,
                messageListener);
    }

    String subscriptionType() {
        return subscriptionType;
    }

    /**
     * Begins message delivery for this service.
     */
    synchronized void start() throws JCSMPException {
        if (started || closing != null) {
            return;
        }
        if (flow != null) {
            flow.start();
        } else if (consumer != null) {
            consumer.start();
        }
        started = true;
    }

    /**
     * Pauses message delivery without releasing resources. After {@code stop()} the receiver can be started again.
     */
    synchronized void stop() {
        if (!started) {
            return;
        }
        if (flow != null) {
            flow.stop();
        } else if (consumer != null) {
            consumer.stop();
        }
        started = false;
    }

    /**
     * Stops delivery and releases the receiver and any direct-topic subscription. Does not close the shared session.
     *
     * @param graceful whether to wait for the in-flight {@code onMessage} call, and its settlement, before releasing
     *                 the receiver
     */
    void close(boolean graceful) throws JCSMPException {
        CompletableFuture<Void> earlierClose;
        CompletableFuture<Void> thisClose = new CompletableFuture<>();
        synchronized (this) {
            earlierClose = closing;
            if (earlierClose == null) {
                closing = thisClose;
                stop();
            }
        }
        if (earlierClose != null) {
            if (graceful) {
                earlierClose.join();
                return;
            }
            // An immediate stop does not wait behind an earlier graceful close: it skips the queued messages and
            // releases the receiver while the in-flight onMessage keeps running.
            if (messageListener != null) {
                messageListener.shutdown(false);
            }
            releaseReceiver();
            return;
        }
        try {
            if (messageListener != null) {
                messageListener.shutdown(graceful);
            }
        } finally {
            try {
                releaseReceiver();
            } finally {
                thisClose.complete(null);
            }
        }
    }

    /**
     * Closes the receiver once. The call that closes it records the close for the service's metrics, after the close
     * returns: until then an ack can still reach the broker. A concurrent call that finds the receiver already being
     * released records nothing.
     */
    private void releaseReceiver() throws JCSMPException {
        synchronized (this) {
            if (released) {
                return;
            }
            released = true;
        }
        try {
            if (flow != null) {
                flow.close();
            }
            if (consumer != null) {
                try {
                    // A closed session's subscriptions are already gone on the broker.
                    if (directTopic != null && session != null && !session.isClosed()) {
                        removeDirectSubscription();
                    }
                } finally {
                    consumer.close();
                }
            }
        } finally {
            if (messageListener != null) {
                messageListener.receiverClosed();
            }
        }
    }

    private void removeDirectSubscription() throws JCSMPException {
        try {
            session.removeSubscription(directTopic);
        } catch (JCSMPErrorResponseException e) {
            if (e.getSubcodeEx() != JCSMPErrorResponseSubcodeEx.SUBSCRIPTION_NOT_FOUND) {
                throw e;
            }
            LOGGER.warning("Direct topic subscription '" + directTopic.getName() + "' was not found on the broker "
                    + "when the service was detached or stopped; it may not have been re-applied after a reconnect.");
        } catch (ClosedFacilityException | JCSMPTransportException e) {
            // The session is down, so the broker has already dropped its subscriptions.
        }
    }
}
