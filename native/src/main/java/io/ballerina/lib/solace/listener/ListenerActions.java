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

import com.solacesystems.jcsmp.ConsumerFlowProperties;
import com.solacesystems.jcsmp.DurableTopicEndpoint;
import com.solacesystems.jcsmp.EndpointProperties;
import com.solacesystems.jcsmp.FlowReceiver;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.Topic;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.XMLMessageConsumer;
import com.solacesystems.jcsmp.transaction.TransactedSession;
import io.ballerina.lib.solace.ModuleUtils;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.lib.solace.config.ConfigurationUtils;
import io.ballerina.lib.solace.config.ConsumerSubscriptionConfig;
import io.ballerina.lib.solace.config.ListenerConfiguration;
import io.ballerina.lib.solace.config.QueueConsumerConfig;
import io.ballerina.lib.solace.config.TopicConsumerConfig;
import io.ballerina.lib.solace.consumer.AcknowledgementMode;
import io.ballerina.lib.solace.consumer.ConsumerUtils;
import io.ballerina.lib.solace.observability.SolaceEventObserver;
import io.ballerina.lib.solace.observability.SolaceLinkEventHandler;
import io.ballerina.lib.solace.observability.SolaceMetricsUtil;
import io.ballerina.lib.solace.observability.SolaceSessionEventHandler;
import io.ballerina.lib.solace.observability.SolaceTransactionTrace;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.Runtime;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

import static io.ballerina.lib.solace.common.Constants.NATIVE_ATTACH_LOCK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_AUTO_ACK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_CLOSED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_DESTINATION;
import static io.ballerina.lib.solace.common.Constants.NATIVE_DESTINATION_KIND;
import static io.ballerina.lib.solace.common.Constants.NATIVE_EVENT_HANDLER;
import static io.ballerina.lib.solace.common.Constants.NATIVE_RUNTIME;
import static io.ballerina.lib.solace.common.Constants.NATIVE_SERVICES;
import static io.ballerina.lib.solace.common.Constants.NATIVE_SESSION;
import static io.ballerina.lib.solace.common.Constants.NATIVE_STARTED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_STOPPED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TRANSACTED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_LOCK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_SESSION;
import static io.ballerina.lib.solace.common.Constants.NATIVE_URL;
import static io.ballerina.lib.solace.common.Constants.NATIVE_VPN;
import static io.ballerina.lib.solace.consumer.ConsumerUtils.SUBSCRIPTION_TYPE_DIRECT_TOPIC;
import static io.ballerina.lib.solace.consumer.ConsumerUtils.SUBSCRIPTION_TYPE_DURABLE_TOPIC;
import static io.ballerina.lib.solace.consumer.ConsumerUtils.SUBSCRIPTION_TYPE_QUEUE;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.CONTEXT_LISTENER;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.DESTINATION_KIND_QUEUE;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.DESTINATION_KIND_TOPIC;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.UNKNOWN;

/**
 * Listener actions - entry point for the Ballerina Solace {@code Listener} interop. Manages a JCSMP session and a set
 * of attached services, each backed by an asynchronous {@link FlowReceiver} (queue / durable topic endpoint) or an
 * {@link XMLMessageConsumer} (direct topic) that pushes messages into the service via {@link SolaceMessageListener}.
 */
public class ListenerActions {

    /**
     * Initialize the listener: create and connect the JCSMP session (and a transacted session if requested).
     *
     * @param env      the Ballerina environment (used to capture the runtime for service callbacks)
     * @param listener the Ballerina listener object
     * @param url      the broker URL
     * @param config   the connection configuration
     * @return null on success, BError on failure
     */
    public static Object init(Environment env, BObject listener, BString url, BMap<BString, Object> config) {
        JCSMPSession session = null;
        TransactedSession txSession = null;
        String messageVpn = UNKNOWN;
        SolaceEventObserver eventObserver = SolaceEventObserver.forListener(url.getValue());
        try {
            ListenerConfiguration listenerConfig = new ListenerConfiguration(config);
            messageVpn = listenerConfig.connectionConfig().messageVpn();
            JCSMPProperties props =
                    ConfigurationUtils.buildJCSMPProperties(url.getValue(), listenerConfig.connectionConfig());
            ConfigurationUtils.applyReceiveTimestampProperty(props, listenerConfig.generateReceiveTimestamps(),
                    listenerConfig.calculateMessageExpiration());
            SolaceSessionEventHandler eventHandler =
                    new SolaceSessionEventHandler(CONTEXT_LISTENER, url.getValue(), messageVpn);
            session = JCSMPFactory.onlyInstance().createSession(props, null,
                    new SolaceLinkEventHandler(eventHandler, eventObserver));
            session.connect();
            eventHandler.markConnected();

            boolean isTransacted = listenerConfig.connectionConfig().transacted();
            txSession = isTransacted ? session.createTransactedSession() : null;

            listener.addNativeData(NATIVE_SESSION, session);
            listener.addNativeData(NATIVE_TX_SESSION, txSession);
            listener.addNativeData(NATIVE_TX_LOCK, txSession != null ? new ReentrantLock(true) : null);
            listener.addNativeData(NATIVE_TRANSACTED, isTransacted);
            listener.addNativeData(NATIVE_CLOSED, false);
            listener.addNativeData(NATIVE_STARTED, false);
            listener.addNativeData(NATIVE_URL, url.getValue());
            listener.addNativeData(NATIVE_VPN, messageVpn);
            listener.addNativeData(NATIVE_EVENT_HANDLER, eventHandler);
            listener.addNativeData(NATIVE_RUNTIME, env.getRuntime());
            // Concurrent map: attach()/detach() run concurrently with start()/gracefulStop()/immediateStop()
            // iterating this map (dynamic attach after start is supported), so a plain HashMap/LinkedHashMap
            // would risk a ConcurrentModificationException or corrupting the map.
            listener.addNativeData(NATIVE_SERVICES, new ConcurrentHashMap<BObject, AttachedService>());
            // Serializes attach()/detach() so the duplicate-attach check, receiver creation, and map update
            // happen atomically.
            listener.addNativeData(NATIVE_ATTACH_LOCK, new Object());
            eventObserver.attach(listener);
            eventObserver.linkState(true);
            if (isTransacted) {
                SolaceTransactionTrace.attach(listener);
            }
            return null;
        } catch (Exception e) {
            if (txSession != null) {
                CommonUtils.closeQuietly(txSession::close);
            }
            if (session != null) {
                CommonUtils.closeQuietly(session::closeSession);
            }
            SolaceMetricsUtil.reportConnectionError(CONTEXT_LISTENER, url.getValue(), messageVpn);
            return CommonUtils.createError("Failed to initialize listener", e);
        }
    }

    /**
     * Attach a service to the listener. Reads the {@code @solace:ServiceConfig} annotation, validates the service's
     * {@code onMessage} method, and creates the backing receiver. If the listener is already started, delivery to the
     * newly attached service begins immediately.
     *
     * @param listener the Ballerina listener object
     * @param service  the Ballerina service object
     * @param name     optional service name (unused; subscription comes from the annotation)
     * @return null on success, BError on failure
     */
    public static Object attach(BObject listener, BObject service, Object name) {
        try {
            synchronized (attachLock(listener)) {
                if (isClosed(listener)) {
                    return CommonUtils.createError("Listener is closed");
                }
                if (servicesMap(listener).containsKey(service)) {
                    return CommonUtils.createError("Service is already attached to this listener");
                }

                Runtime runtime = (Runtime) listener.getNativeData(NATIVE_RUNTIME);
                Service nativeService = new Service(service);

                BMap<BString, Object> serviceConfig = Service.getServiceConfigAnnotation(service);
                ConsumerSubscriptionConfig subscriptionConfig = ConsumerSubscriptionConfig.fromBMap(serviceConfig);
                subscriptionConfig.validate();
                boolean isTransacted = (Boolean) listener.getNativeData(NATIVE_TRANSACTED);

                // On a transacted listener, settlement only happens via caller->commit()/rollback() on the shared
                // transacted session; AUTO_ACK would call message.ackMessage(), which is a no-op on a transacted
                // flow, so messages would never actually be committed and would redeliver indefinitely.
                if (isTransacted && subscriptionConfig.ackMode() == AcknowledgementMode.AUTO_ACK) {
                    return CommonUtils.createError(
                            "AUTO_ACK is not supported on a transacted listener; message settlement must be driven "
                                    + "explicitly via caller->commit()/caller->rollback(). Set ackMode: "
                                    + "solace:CLIENT_ACK on the service configuration.");
                }

                if (subscriptionConfig instanceof TopicConsumerConfig topicConfig) {
                    if (isTransacted && !topicConfig.isDurable()) {
                        return CommonUtils.createError(
                                "Transacted mode is not supported for direct topic subscriptions. "
                                + "Use DURABLE endpoint type for guaranteed delivery with transactions.");
                    }
                    if (!topicConfig.isDurable() && hasDirectTopicService(listener)) {
                        return CommonUtils.createError("Only one direct topic service can be attached per listener. "
                                + "Use a separate listener or a durable topic endpoint.");
                    }
                }

                // Direct topic messages are not guaranteed and carry no acknowledgement, so auto-settle only
                // applies to flow-based subscriptions (queues and durable topic endpoints).
                boolean directTopic = subscriptionConfig instanceof TopicConsumerConfig topicConfig
                        && !topicConfig.isDurable();
                boolean autoAck = subscriptionConfig.ackMode() == AcknowledgementMode.AUTO_ACK && !directTopic;

                JCSMPSession session = (JCSMPSession) listener.getNativeData(NATIVE_SESSION);
                TransactedSession txSession = (TransactedSession) listener.getNativeData(NATIVE_TX_SESSION);

                String url = (String) listener.getNativeData(NATIVE_URL);
                String vpn = (String) listener.getNativeData(NATIVE_VPN);
                String destinationName = ConsumerUtils.extractDestinationName(subscriptionConfig);
                String destinationKind = subscriptionConfig instanceof TopicConsumerConfig
                        ? DESTINATION_KIND_TOPIC : DESTINATION_KIND_QUEUE;

                // Create the Caller supplied to onMessage for explicit ack/nack and transaction control.
                BObject caller = ValueCreator.createObjectValue(ModuleUtils.getModule(), "Caller");
                caller.addNativeData(NATIVE_TX_SESSION, txSession);
                caller.addNativeData(NATIVE_TX_LOCK, listener.getNativeData(NATIVE_TX_LOCK));
                caller.addNativeData(NATIVE_CLOSED, false);
                caller.addNativeData(NATIVE_URL, url);
                caller.addNativeData(NATIVE_VPN, vpn);
                caller.addNativeData(NATIVE_DESTINATION, destinationName);
                caller.addNativeData(NATIVE_DESTINATION_KIND, destinationKind);
                caller.addNativeData(NATIVE_AUTO_ACK, autoAck);
                // The service's event_* observer and the listener's transaction travel with its Caller
                SolaceEventObserver.Settlement settlement = directTopic ? SolaceEventObserver.Settlement.NONE
                        : isTransacted ? SolaceEventObserver.Settlement.TRANSACTED
                        : SolaceEventObserver.Settlement.EXPLICIT;
                String durableEndpoint = subscriptionConfig instanceof TopicConsumerConfig topicConfig
                        && topicConfig.isDurable() ? topicConfig.endpointName() : null;
                SolaceEventObserver.of(listener).forService(destinationName, destinationKind, durableEndpoint,
                        settlement).shareWith(caller);
                SolaceTransactionTrace.share(listener, caller);

                boolean nonTransactedFlow = !directTopic && !isTransacted;
                SolaceMessageListener messageListener = new SolaceMessageListener(runtime, nativeService, caller,
                        autoAck, nonTransactedFlow, url, vpn, destinationName, destinationKind);

                AttachedService attached = createReceiver(session, txSession, isTransacted, subscriptionConfig,
                        messageListener);

                // Start before registering, so a failed start() closes the receiver instead of leaking it.
                boolean started = (Boolean) listener.getNativeData(NATIVE_STARTED);
                if (started) {
                    try {
                        attached.start();
                    } catch (Exception e) {
                        CommonUtils.closeQuietly(() -> attached.close(false));
                        throw e;
                    }
                }
                servicesMap(listener).put(service, attached);
                return null;
            }
        } catch (BError e) {
            return e;
        } catch (Exception e) {
            return CommonUtils.createError("Failed to attach service", e);
        }
    }

    /**
     * Detach a service: stop and close its receiver and drop it from the listener.
     *
     * @param env      the Ballerina environment, used to yield the strand while waiting
     * @param listener the Ballerina listener object
     * @param service  the Ballerina service object
     * @return null on success, BError on failure
     */
    public static Object detach(Environment env, BObject listener, BObject service) {
        try {
            AttachedService attached;
            synchronized (attachLock(listener)) {
                attached = servicesMap(listener).get(service);
            }
            if (attached == null) {
                return null;
            }
            // Wait outside the attach lock and with the strand yielded, so onMessage can still use the listener. The
            // service stays registered until it is closed, so attach still sees its queue or topic as taken.
            Exception e = env.yieldAndRun(() -> CommonUtils.attemptClose(() -> attached.close(true)));
            synchronized (attachLock(listener)) {
                servicesMap(listener).remove(service, attached);
            }
            return e == null ? null : CommonUtils.createError("Failed to detach service", e);
        } catch (RuntimeException e) {
            return CommonUtils.createError("Failed to detach service", e);
        }
    }

    /**
     * Start the listener: begin delivery for all attached services.
     *
     * @param listener the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object start(BObject listener) {
        try {
            synchronized (attachLock(listener)) {
                if (isClosed(listener)) {
                    return CommonUtils.createError("Listener is closed");
                }
                for (AttachedService attached : servicesMap(listener).values()) {
                    attached.start();
                }
                listener.addNativeData(NATIVE_STARTED, true);
                return null;
            }
        } catch (Exception e) {
            return CommonUtils.createError("Failed to start listener", e);
        }
    }

    /**
     * Gracefully stop the listener: pause delivery (letting in-flight processing finish) and release all resources.
     *
     * @param env      the Ballerina environment, used to yield the strand while waiting
     * @param listener the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object gracefulStop(Environment env, BObject listener) {
        return env.yieldAndRun(() -> stop(listener, true));
    }

    /**
     * Immediately stop the listener: release all resources without waiting for in-flight processing.
     *
     * @param env      the Ballerina environment, used to yield the strand while waiting
     * @param listener the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object immediateStop(Environment env, BObject listener) {
        return env.yieldAndRun(() -> stop(listener, false));
    }

    private static Object stop(BObject listener, boolean graceful) {
        StopInProgress earlierStop;
        StopInProgress thisStop;
        synchronized (attachLock(listener)) {
            earlierStop = (StopInProgress) listener.getNativeData(NATIVE_STOPPED);
            if (earlierStop == null) {
                Map<BObject, AttachedService> attached = servicesMap(listener);
                thisStop = new StopInProgress(new CompletableFuture<>(), new ArrayList<>(attached.values()),
                        new AtomicBoolean());
                listener.addNativeData(NATIVE_STOPPED, thisStop);
                attached.clear();
                listener.addNativeData(NATIVE_STARTED, false);
                listener.addNativeData(NATIVE_CLOSED, true);
            } else {
                thisStop = null;
            }
        }
        if (earlierStop != null) {
            if (graceful) {
                // A later graceful stop returns once the first one has released everything.
                earlierStop.done().join();
                return null;
            }
            // A later immediateStop does not wait behind a graceful stop that is waiting on onMessage.
            return releaseListener(listener, earlierStop, false);
        }
        try {
            return releaseListener(listener, thisStop, graceful);
        } finally {
            thisStop.done().complete(null);
        }
    }

    private record StopInProgress(CompletableFuture<Void> done, List<AttachedService> services,
                                  AtomicBoolean sessionReleased) {
    }

    private static Object releaseListener(BObject listener, StopInProgress stop, boolean graceful) {
        List<AttachedService> services = stop.services();
        // The waits below run outside the attach lock, so an in-flight onMessage can still call the listener.
        Exception firstError = null;
        // Stop delivery to every service before waiting on any of them, so none keeps receiving meanwhile.
        for (AttachedService attached : services) {
            Exception e = CommonUtils.attemptClose(attached::stop);
            firstError = firstError == null ? e : firstError;
        }
        for (AttachedService attached : services) {
            Exception e = CommonUtils.attemptClose(() -> attached.close(graceful));
            firstError = firstError == null ? e : firstError;
        }

        if (!stop.sessionReleased().compareAndSet(false, true)) {
            return firstError == null ? null : CommonUtils.createError("Failed to stop listener", firstError);
        }
        TransactedSession txSession = (TransactedSession) listener.getNativeData(NATIVE_TX_SESSION);
        if (txSession != null) {
            Exception e = CommonUtils.attemptClose(txSession::close);
            firstError = firstError == null ? e : firstError;
        }
        JCSMPSession session = (JCSMPSession) listener.getNativeData(NATIVE_SESSION);
        if (session != null) {
            Exception e = CommonUtils.attemptClose(session::closeSession);
            firstError = firstError == null ? e : firstError;
        }
        SolaceSessionEventHandler.markDisconnected(listener);
        SolaceEventObserver.of(listener).closed();

        if (firstError != null) {
            return CommonUtils.createError("Failed to stop listener", firstError);
        }
        return null;
    }

    /**
     * Forces client acknowledgement: JCSMP auto-ack would ack when {@code onReceive} returns, before {@code onMessage}
     * runs, so {@link SolaceMessageListener} settles AUTO_ACK messages itself.
     */
    private static void configureListenerFlowProperties(ConsumerFlowProperties flowProps,
                                                        ConsumerSubscriptionConfig subscriptionConfig,
                                                        boolean isTransacted) {
        ConsumerUtils.configureFlowProperties(flowProps, subscriptionConfig);
        flowProps.setAckMode(JCSMPProperties.SUPPORTED_MESSAGE_ACK_CLIENT);
        if (!isTransacted) {
            flowProps.addRequiredSettlementOutcomes(XMLMessage.Outcome.FAILED, XMLMessage.Outcome.REJECTED);
        }
    }

    private static AttachedService createReceiver(JCSMPSession session, TransactedSession txSession,
                                                  boolean isTransacted, ConsumerSubscriptionConfig subscriptionConfig,
                                                  SolaceMessageListener messageListener)
            throws Exception {
        if (subscriptionConfig instanceof QueueConsumerConfig queueConfig) {
            Queue queue = JCSMPFactory.onlyInstance().createQueue(queueConfig.queueName());
            ConsumerFlowProperties flowProps = new ConsumerFlowProperties();
            flowProps.setEndpoint(queue);
            configureListenerFlowProperties(flowProps, queueConfig, isTransacted);
            FlowReceiver flow = isTransacted
                    ? txSession.createFlow(messageListener, flowProps, null)
                    : session.createFlow(messageListener, flowProps, null);
            return AttachedService.forFlow(SUBSCRIPTION_TYPE_QUEUE, flow, messageListener);
        }

        TopicConsumerConfig topicConfig = (TopicConsumerConfig) subscriptionConfig;
        if (topicConfig.isDurable()) {
            DurableTopicEndpoint endpoint =
                    JCSMPFactory.onlyInstance().createDurableTopicEndpoint(topicConfig.endpointName());
            Topic topic = JCSMPFactory.onlyInstance().createTopic(topicConfig.topicName());
            session.provision(endpoint, new EndpointProperties(), JCSMPSession.FLAG_IGNORE_ALREADY_EXISTS);

            ConsumerFlowProperties flowProps = new ConsumerFlowProperties();
            flowProps.setEndpoint(endpoint);
            flowProps.setNewSubscription(topic);
            configureListenerFlowProperties(flowProps, topicConfig, isTransacted);
            FlowReceiver flow = isTransacted
                    ? txSession.createFlow(messageListener, flowProps, null)
                    : session.createFlow(messageListener, flowProps, null);
            return AttachedService.forFlow(SUBSCRIPTION_TYPE_DURABLE_TOPIC, flow, messageListener);
        }

        // Direct topic: asynchronous XMLMessageConsumer bound to the session.
        Topic topic = JCSMPFactory.onlyInstance().createTopic(topicConfig.topicName());
        XMLMessageConsumer consumer = session.getMessageConsumer(messageListener);
        try {
            session.addSubscription(topic);
        } catch (Exception e) {
            CommonUtils.closeQuietly(consumer::close);
            throw e;
        }
        return AttachedService.forDirectTopic(consumer, topic, session, messageListener);
    }

    private static boolean hasDirectTopicService(BObject listener) {
        for (AttachedService attached : servicesMap(listener).values()) {
            if (SUBSCRIPTION_TYPE_DIRECT_TOPIC.equals(attached.subscriptionType())) {
                return true;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private static Map<BObject, AttachedService> servicesMap(BObject listener) {
        return (Map<BObject, AttachedService>) listener.getNativeData(NATIVE_SERVICES);
    }

    private static Object attachLock(BObject listener) {
        return listener.getNativeData(NATIVE_ATTACH_LOCK);
    }

    private static boolean isClosed(BObject listener) {
        Boolean closed = (Boolean) listener.getNativeData(NATIVE_CLOSED);
        return closed != null && closed;
    }
}
