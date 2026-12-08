/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.org).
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

package io.ballerina.lib.solace.producer;

import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.ProducerFlowProperties;
import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.XMLMessageProducer;
import com.solacesystems.jcsmp.transaction.TransactedSession;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.lib.solace.common.DestinationConverter;
import io.ballerina.lib.solace.config.ConfigurationUtils;
import io.ballerina.lib.solace.config.ProducerConfiguration;
import io.ballerina.lib.solace.observability.SolaceEventObserver;
import io.ballerina.lib.solace.observability.SolaceEventTracingUtil;
import io.ballerina.lib.solace.observability.SolaceLinkEventHandler;
import io.ballerina.lib.solace.observability.SolaceMetricsUtil;
import io.ballerina.lib.solace.observability.SolaceSessionEventHandler;
import io.ballerina.lib.solace.observability.SolaceTracingUtil;
import io.ballerina.lib.solace.observability.SolaceTransactionTrace;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BArray;
import io.ballerina.runtime.api.values.BDecimal;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObserverContext;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.solace.common.Constants.NATIVE_CLOSED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_CLOSE_LOCK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_EVENT_HANDLER;
import static io.ballerina.lib.solace.common.Constants.NATIVE_PUBLISH_ACK_TRACKER;
import static io.ballerina.lib.solace.common.Constants.NATIVE_PRODUCER;
import static io.ballerina.lib.solace.common.Constants.NATIVE_SESSION;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TRANSACTED;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_LOCK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_SESSION;
import static io.ballerina.lib.solace.common.Constants.NATIVE_URL;
import static io.ballerina.lib.solace.common.Constants.NATIVE_VPN;
import static io.ballerina.lib.solace.common.MessageFieldConstants.DELIVERY_MODE_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PAYLOAD_KEY;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.CONTEXT_PRODUCER;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.DESTINATION_KIND_QUEUE;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.DESTINATION_KIND_TOPIC;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_CLOSE;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_COMMIT;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_PUBLISH;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_ROLLBACK;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.UNKNOWN;

/**
 * Producer actions - main entry point for Ballerina MessageProducer interop.
 */
public class ProducerActions {

    private static final Logger LOGGER = Logger.getLogger(ProducerActions.class.getName());

    private static final BString QUEUE_NAME_KEY = StringUtils.fromString("queueName");
    private static final BString TOPIC_NAME_KEY = StringUtils.fromString("topicName");
    private static final Duration PUBLISH_ACK_DRAIN_TIMEOUT = Duration.ofSeconds(30);
    private static final String PUBLISH_REJECTED_ERROR = "PublishRejectedError";

    /**
     * Initialize the producer with connection URL and configuration. Creates either a transacted or non-transacted
     * producer based on configuration.
     *
     * @param producer the Ballerina producer object
     * @param url      the broker URL
     * @param config   the producer configuration
     * @return null on success, BError on failure
     */
    public static BError init(BObject producer, BString url, BMap<BString, Object> config) {
        JCSMPSession session = null;
        TransactedSession txSession = null;
        String messageVpn = UNKNOWN;
        SolaceEventObserver eventObserver = SolaceEventObserver.forClient(url.getValue());
        try {
            // Create configuration objects from Ballerina map
            ProducerConfiguration producerConfig = new ProducerConfiguration(config);
            messageVpn = producerConfig.connectionConfig().messageVpn();

            // Build JCSMP properties from configuration (URL passed separately)
            JCSMPProperties jcsmpProps = ConfigurationUtils.buildJCSMPProperties(
                    url.getValue(),
                    producerConfig.connectionConfig());
            ConfigurationUtils.applyProducerTimestampProperties(
                    jcsmpProps,
                    producerConfig.generateSendTimestamps(),
                    producerConfig.generateSequenceNumbers());

            // Create and connect base JCSMP session.
            SolaceSessionEventHandler eventHandler =
                    new SolaceSessionEventHandler(CONTEXT_PRODUCER, url.getValue(), messageVpn);
            session = JCSMPFactory.onlyInstance().createSession(jcsmpProps, null,
                    new SolaceLinkEventHandler(eventHandler, eventObserver));
            session.connect();
            eventHandler.markConnected();

            boolean isTransacted = producerConfig.connectionConfig().transacted();
            PublishAcknowledgementTracker acknowledgementTracker =
                    isTransacted ? null : new PublishAcknowledgementTracker();
            XMLMessageProducer xmlProducer;

            if (isTransacted) {
                // Transacted mode: Create TransactedSession and producer within it
                txSession = session.createTransactedSession();
                PublishEventHandler publishEventHandler =
                        new PublishEventHandler(url.getValue(), messageVpn);

                // IMPORTANT: Must first call getMessageProducer on base session before creating transacted producer
                session.getMessageProducer(publishEventHandler);

                // Create producer within transacted session with streaming callback
                ProducerFlowProperties flowProps = new ProducerFlowProperties();
                xmlProducer = txSession.createProducer(flowProps, publishEventHandler);
            } else {
                // Non-transacted mode: Use regular session producer
                xmlProducer = session.getMessageProducer(
                        new PublishEventHandler(url.getValue(), messageVpn, acknowledgementTracker));
            }

            // Store session references in native data
            producer.addNativeData(NATIVE_SESSION, session);
            producer.addNativeData(NATIVE_TX_SESSION, txSession);
            producer.addNativeData(NATIVE_TX_LOCK, txSession != null ? new ReentrantLock(true) : null);
            producer.addNativeData(NATIVE_TRANSACTED, isTransacted);
            producer.addNativeData(NATIVE_PRODUCER, xmlProducer);
            producer.addNativeData(NATIVE_CLOSED, false);
            producer.addNativeData(NATIVE_CLOSE_LOCK, new ReentrantLock());
            producer.addNativeData(NATIVE_URL, url.getValue());
            producer.addNativeData(NATIVE_VPN, messageVpn);
            producer.addNativeData(NATIVE_EVENT_HANDLER, eventHandler);
            producer.addNativeData(NATIVE_PUBLISH_ACK_TRACKER, acknowledgementTracker);
        } catch (Exception e) {
            if (txSession != null) {
                CommonUtils.closeQuietly(txSession::close);
            }
            if (session != null) {
                CommonUtils.closeQuietly(session::closeSession);
            }
            SolaceMetricsUtil.reportConnectionError(CONTEXT_PRODUCER, url.getValue(), messageVpn);
            return CommonUtils.createError("Failed to initialize producer", e);
        }

        // Observability only, deliberately outside the block above: the producer is fully created by this point, so a
        // failure here must not run the cleanup and report an init failure for an init that succeeded.
        SolaceMetricsUtil.reportNewProducer(producer);
        eventObserver.attach(producer);
        eventObserver.linkState(true);
        if (Boolean.TRUE.equals(producer.getNativeData(NATIVE_TRANSACTED))) {
            SolaceTransactionTrace.attach(producer);
        }
        return null;
    }

    /**
     * Send a message to the specified destination.
     *
     * @param env            the Ballerina environment, for tracing and to yield the strand while waiting
     * @param producer       the Ballerina producer object
     * @param message        the message to send
     * @param destinationMap the destination (Topic or Queue)
     * @return null on success, BError on failure
     */
    public static BError send(Environment env, BObject producer, BMap<BString, Object> message,
                              BMap<BString, Object> destinationMap) {
        return publish(env, producer, message, destinationMap, null);
    }

    /**
     * Send a guaranteed message to the specified destination and wait until the broker acknowledges it.
     *
     * @param env            the Ballerina environment, for tracing and to yield the strand while waiting
     * @param producer       the Ballerina producer object
     * @param message        the message to send
     * @param destinationMap the destination (Topic or Queue)
     * @param timeout        the maximum time in seconds to wait for the broker acknowledgement
     * @return null if the broker acknowledged the message, otherwise a BError
     */
    public static BError sendAwaitAcknowledgement(Environment env, BObject producer, BMap<BString, Object> message,
                                                  BMap<BString, Object> destinationMap, BDecimal timeout) {
        Boolean transacted = (Boolean) producer.getNativeData(NATIVE_TRANSACTED);
        if (transacted != null && transacted) {
            return reportPublishFailure(producer, getDestinationName(destinationMap),
                    getDestinationKind(destinationMap), "Awaiting acknowledgement is not supported for transacted " +
                            "producers, use commit() to confirm the published messages");
        }
        Duration acknowledgementTimeout =
                Duration.ofMillis(timeout.decimalValue().multiply(BigDecimal.valueOf(1000)).longValue());
        return publish(env, producer, message, destinationMap, acknowledgementTimeout);
    }

    /**
     * Publishes a message, and when an acknowledgement timeout is given, waits for the broker to acknowledge a
     * guaranteed message.
     */
    private static BError publish(Environment env, BObject producer, BMap<BString, Object> message,
                                  BMap<BString, Object> destinationMap, Duration acknowledgementTimeout) {
        String destinationName = getDestinationName(destinationMap);
        String destinationKind = getDestinationKind(destinationMap);
        SolaceTracingUtil.traceResourceInvocation(env, producer, destinationName);
        SolaceEventObserver eventObserver = SolaceEventObserver.of(producer);
        ObserverContext callContext =
                SolaceEventTracingUtil.startCall(env, eventObserver, destinationName, destinationKind);
        PublishAcknowledgementTracker tracker = null;
        Long correlationKey = null;
        PublishAcknowledgementTracker.AwaitedPublish awaitedPublish = null;
        boolean sent = false;
        try {
            XMLMessageProducer xmlProducer = (XMLMessageProducer) producer.getNativeData(NATIVE_PRODUCER);
            if (xmlProducer == null) {
                return reportPublishFailure(producer, destinationName, destinationKind, "Producer not initialized");
            }

            Boolean closed = (Boolean) producer.getNativeData(NATIVE_CLOSED);
            if (closed != null && closed) {
                return reportPublishFailure(producer, destinationName, destinationKind, "Producer is closed");
            }

            XMLMessage jcsmpMessage = MessageConverter.toJCSMPMessage(message);
            injectTraceContext(env, jcsmpMessage);

            if (destinationMap == null || destinationMap.isEmpty()) {
                return reportPublishFailure(producer, destinationName, destinationKind,
                        "Destination must be specified");
            }

            Destination destination = createDestinationFromMap(destinationMap);
            com.solacesystems.jcsmp.Destination jcsmpDestination =
                    DestinationConverter.fromDestinationInterface(destination);

            tracker = (PublishAcknowledgementTracker) producer.getNativeData(NATIVE_PUBLISH_ACK_TRACKER);
            if (tracker != null && jcsmpMessage.getDeliveryMode() != com.solacesystems.jcsmp.DeliveryMode.DIRECT) {
                try {
                    if (acknowledgementTimeout != null) {
                        awaitedPublish = tracker.registerAwaited();
                        correlationKey = awaitedPublish.key();
                    } else {
                        correlationKey = tracker.register();
                    }
                    jcsmpMessage.setCorrelationKey(correlationKey);
                } catch (IllegalStateException e) {
                    return reportPublishFailure(producer, destinationName, destinationKind, "Producer is closing");
                }
            }

            final XMLMessage finalMessage = jcsmpMessage;
            final com.solacesystems.jcsmp.Destination finalDestination = jcsmpDestination;
            final Long finalCorrelationKey = correlationKey;
            long startNanos = System.nanoTime();
            ReentrantLock txLock = (ReentrantLock) producer.getNativeData(NATIVE_TX_LOCK);
            SolaceTransactionTrace transaction = SolaceTransactionTrace.of(producer);
            Map<String, String> sendContext =
                    transaction == null ? null : SolaceEventTracingUtil.traceContextOf(callContext);
            Object result = CommonUtils.executeBlocking(env, CommonUtils.serialized(txLock,
                    sendTask(eventObserver, xmlProducer, finalMessage, finalDestination, transaction, sendContext)));

            if (result instanceof BError bError) {
                if (tracker != null && finalCorrelationKey != null) {
                    tracker.cancel(finalCorrelationKey);
                }
                SolaceMetricsUtil.reportProducerError(producer, destinationName, destinationKind, ERROR_TYPE_PUBLISH);
                eventObserver.published(destinationName, destinationKind, false, 0);
                return CommonUtils.createError(bError.getMessage());
            }
            sent = true;

            if (awaitedPublish != null) {
                final PublishAcknowledgementTracker.AwaitedPublish finalAwaitedPublish = awaitedPublish;
                Object acknowledgementResult = CommonUtils.executeBlocking(env, () -> awaitAcknowledgement(
                        finalAwaitedPublish, acknowledgementTimeout, destinationName));
                if (acknowledgementResult instanceof BError acknowledgementError) {
                    // Settled only now that the caller gets the error; a cancelled wait leaves the publish to close().
                    if (PUBLISH_REJECTED_ERROR.equals(acknowledgementError.getType().getName())) {
                        tracker.claimRejection(awaitedPublish.key());
                    } else {
                        // A timeout or interrupt leaves the outcome unknown, so it is not reported again on close.
                        tracker.cancel(awaitedPublish.key());
                    }
                    SolaceMetricsUtil.reportProducerError(producer, destinationName, destinationKind,
                            ERROR_TYPE_PUBLISH);
                    eventObserver.published(destinationName, destinationKind, false, 0);
                    return acknowledgementError;
                }
            }
            long elapsedNanos = System.nanoTime() - startNanos;

            int size = getPayloadSize(message);
            SolaceMetricsUtil.reportPublish(producer, destinationName, destinationKind, getDeliveryMode(message), size,
                    elapsedNanos);
            eventObserver.published(destinationName, destinationKind, true,
                    SolaceEventObserver.payloadSize(jcsmpMessage));
            SolaceEventTracingUtil.tracePublish(callContext, jcsmpMessage);
            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            // A key whose message was never sent would hold close() for its drain timeout. A sent message keeps its
            // key, so a later broker rejection is still reported by close().
            boolean messageSent = sent || (e.taskCompleted() && !(e.taskResult() instanceof BError));
            if (tracker != null && correlationKey != null) {
                if (messageSent) {
                    // An unreported rejection stays unclaimed in the tracker, so close() reports it.
                    tracker.detachAwaiter(correlationKey);
                } else {
                    tracker.cancel(correlationKey);
                }
            }
            throw e.panic();
        } catch (Exception e) {
            if (tracker != null && correlationKey != null) {
                tracker.cancel(correlationKey);
            }
            SolaceMetricsUtil.reportProducerError(producer, destinationName, destinationKind, ERROR_TYPE_PUBLISH);
            eventObserver.published(destinationName, destinationKind, false, 0);
            return CommonUtils.createError("Failed to send message", e);
        }
    }

    /**
     * The send a publish runs under the transacted session's lock. A send in a transaction is recorded before the
     * lock is released, so a commit or rollback on another strand ends the transaction either before the send or
     * after it is recorded.
     */
    static CommonUtils.RunnableWithException sendTask(SolaceEventObserver eventObserver,
                                                      XMLMessageProducer xmlProducer, XMLMessage message,
                                                      com.solacesystems.jcsmp.Destination destination,
                                                      SolaceTransactionTrace transaction,
                                                      Map<String, String> sendContext) {
        return eventObserver.reachingBroker(() -> {
            xmlProducer.send(message, destination);
            if (transaction != null) {
                transaction.published(sendContext);
            }
        });
    }

    /**
     * The commit or rollback run under the transacted session's lock. It ends the transaction as its first step, so
     * a send recorded under the same lock belongs to the transaction the broker commits or rolls back with it.
     */
    static CommonUtils.RunnableWithException endTransactionTask(BObject producer,
                                                                SolaceTransactionTrace.Pending transaction,
                                                                SolaceEventObserver eventObserver,
                                                                TransactedSession txSession, boolean commit) {
        return SolaceTransactionTrace.ending(producer, transaction,
                eventObserver.reachingBroker(commit ? txSession::commit : txSession::rollback));
    }

    /**
     * Waits for the broker to acknowledge a guaranteed message.
     *
     * @return null if the broker acknowledged the message, otherwise the error to return from the send
     */
    private static BError awaitAcknowledgement(PublishAcknowledgementTracker.AwaitedPublish awaitedPublish,
                                               Duration timeout, String destinationName) {
        try {
            awaitedPublish.confirmation().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return null;
        } catch (TimeoutException e) {
            return CommonUtils.createError(String.format(
                    "Timed out after %d ms waiting for the broker to acknowledge the message published to '%s'",
                    timeout.toMillis(), destinationName));
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof JCSMPException) {
                return CommonUtils.createError(PUBLISH_REJECTED_ERROR, String.format(
                        "The broker rejected the message published to '%s': %s", destinationName,
                        cause.getMessage()));
            }
            return CommonUtils.createError(String.format(
                    "Failed to confirm the message published to '%s'", destinationName), cause);
        } catch (InterruptedException e) {
            // Reported as an error; the flag is not restored because this runs on the calling strand's thread.
            return CommonUtils.createError(String.format(
                    "Interrupted while waiting for the broker to acknowledge the message published to '%s'",
                    destinationName), e);
        }
    }

    /**
     * Counts a publish that failed before reaching the broker and returns the error.
     */
    private static BError reportPublishFailure(BObject producer, String destinationName, String destinationKind,
                                         String errorMessage) {
        SolaceMetricsUtil.reportProducerError(producer, destinationName, destinationKind, ERROR_TYPE_PUBLISH);
        SolaceEventObserver.of(producer).published(destinationName, destinationKind, false, 0);
        return CommonUtils.createError(errorMessage);
    }

    /**
     * Puts the publishing span's trace context on the outbound message, both in the user properties and in the
     * message's native trace-context field.
     */
    private static void injectTraceContext(Environment env, XMLMessage jcsmpMessage) {
        try {
            SolaceTracingUtil.applyTraceContext(env, jcsmpMessage);
        } catch (Throwable t) {
            LOGGER.log(Level.WARNING,
                    "Failed to attach the trace context to the outbound message; publishing it untraced", t);
        }
    }

    /**
     * Commit the current transaction. Only valid for transacted producers (when connectionConfig.transacted = true).
     *
     * @param env      the Ballerina environment, used to yield the strand while waiting
     * @param producer the Ballerina producer object
     * @return null on success, BError on failure
     */
    public static BError commit(Environment env, BObject producer) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(producer);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        SolaceTransactionTrace.Pending transaction = new SolaceTransactionTrace.Pending();
        try {
            Boolean transacted = (Boolean) producer.getNativeData(NATIVE_TRANSACTED);
            if (transacted == null || !transacted) {
                return reportProducerFailure(producer, ERROR_TYPE_COMMIT,
                        "commit() can only be called on transacted producers. " +
                                "Set connectionConfig.transacted = true to enable transactions."
                );
            }

            TransactedSession txSession = (TransactedSession) producer.getNativeData(NATIVE_TX_SESSION);
            if (txSession == null) {
                return reportProducerFailure(producer, ERROR_TYPE_COMMIT, "TransactedSession not initialized");
            }

            Boolean closed = (Boolean) producer.getNativeData(NATIVE_CLOSED);
            if (closed != null && closed) {
                return reportProducerFailure(producer, ERROR_TYPE_COMMIT, "Producer is closed");
            }

            // Commit transaction on TransactedSession (blocking operation)
            ReentrantLock txLock = (ReentrantLock) producer.getNativeData(NATIVE_TX_LOCK);
            Object result = CommonUtils.executeBlocking(env, CommonUtils.serialized(txLock,
                    endTransactionTask(producer, transaction, eventObserver, txSession, true)));
            SolaceTransactionTrace.finish(transaction.ended(), callContext, true, result instanceof BError);

            if (result instanceof BError) {
                SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_COMMIT);
                return (BError) result;
            }

            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            if (e.taskCompleted()) {
                SolaceTransactionTrace.finish(transaction.ended(), callContext, true, e.taskResult() instanceof BError);
            }
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_COMMIT);
            return CommonUtils.createError("Failed to commit transaction", e);
        }
    }

    /**
     * Rollback the current transaction. Only valid for transacted producers (when connectionConfig.transacted = true).
     *
     * @param env      the Ballerina environment, used to yield the strand while waiting
     * @param producer the Ballerina producer object
     * @return null on success, BError on failure
     */
    public static BError rollback(Environment env, BObject producer) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(producer);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        SolaceTransactionTrace.Pending transaction = new SolaceTransactionTrace.Pending();
        try {
            Boolean transacted = (Boolean) producer.getNativeData(NATIVE_TRANSACTED);
            if (transacted == null || !transacted) {
                return reportProducerFailure(producer, ERROR_TYPE_ROLLBACK,
                        "rollback() can only be called on transacted producers. " +
                                "Set connectionConfig.transacted = true to enable transactions."
                );
            }

            TransactedSession txSession = (TransactedSession) producer.getNativeData(NATIVE_TX_SESSION);
            if (txSession == null) {
                return reportProducerFailure(producer, ERROR_TYPE_ROLLBACK, "TransactedSession not initialized");
            }

            Boolean closed = (Boolean) producer.getNativeData(NATIVE_CLOSED);
            if (closed != null && closed) {
                return reportProducerFailure(producer, ERROR_TYPE_ROLLBACK, "Producer is closed");
            }

            // Rollback transaction on TransactedSession (blocking operation)
            ReentrantLock txLock = (ReentrantLock) producer.getNativeData(NATIVE_TX_LOCK);
            Object result = CommonUtils.executeBlocking(env, CommonUtils.serialized(txLock,
                    endTransactionTask(producer, transaction, eventObserver, txSession, false)));
            SolaceTransactionTrace.finish(transaction.ended(), callContext, false, result instanceof BError);

            if (result instanceof BError) {
                SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_ROLLBACK);
                return (BError) result;
            }

            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            if (e.taskCompleted()) {
                SolaceTransactionTrace.finish(transaction.ended(), callContext, false,
                        e.taskResult() instanceof BError);
            }
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_ROLLBACK);
            return CommonUtils.createError("Failed to rollback transaction", e);
        }
    }

    /**
     * Close the producer and release resources.
     *
     * @param env      the Ballerina environment, for tracing and to yield the strand while waiting
     * @param producer the Ballerina producer object
     * @return null on success, BError on failure
     */
    public static BError close(Environment env, BObject producer) {
        SolaceTracingUtil.traceResourceInvocation(env, producer);
        return CommonUtils.yieldToClose(env, () -> closeProducer(producer));
    }

    private static BError closeProducer(BObject producer) {
        // close now yields, so two strands can reach here together; only the first one closes. A ReentrantLock, unlike
        // synchronized, does not pin the strand's virtual thread while the close drains publishes.
        ReentrantLock closeLock = (ReentrantLock) producer.getNativeData(NATIVE_CLOSE_LOCK);
        if (closeLock == null) {
            return Boolean.TRUE.equals(producer.getNativeData(NATIVE_CLOSED)) ? null : closeProducerResources(producer);
        }
        closeLock.lock();
        try {
            if (Boolean.TRUE.equals(producer.getNativeData(NATIVE_CLOSED))) {
                return null;
            }
            return closeProducerResources(producer);
        } finally {
            closeLock.unlock();
        }
    }

    private static BError closeProducerResources(BObject producer) {
        XMLMessageProducer xmlProducer = (XMLMessageProducer) producer.getNativeData(NATIVE_PRODUCER);
        TransactedSession txSession = (TransactedSession) producer.getNativeData(NATIVE_TX_SESSION);
        JCSMPSession session = (JCSMPSession) producer.getNativeData(NATIVE_SESSION);
        PublishAcknowledgementTracker tracker =
                (PublishAcknowledgementTracker) producer.getNativeData(NATIVE_PUBLISH_ACK_TRACKER);

        Exception firstError = null;
        PublishAcknowledgementTracker.DrainResult drainResult = null;
        if (tracker != null) {
            tracker.beginClose();
            try {
                drainResult = tracker.awaitSettlement(PUBLISH_ACK_DRAIN_TIMEOUT);
            } catch (InterruptedException e) {
                // Reported as an error; the flag is not restored because this runs on the calling strand's thread.
                firstError = e;
            }
        }

        // Attempt to close every resource independently so one failure doesn't block the rest. A transacted producer
        // and session must be used serially, so wait for the send or commit in progress.
        ReentrantLock txLock = (ReentrantLock) producer.getNativeData(NATIVE_TX_LOCK);
        Exception closeError = CommonUtils.attemptClose(CommonUtils.serialized(txLock, () -> {
            Exception producerError = xmlProducer != null ? CommonUtils.attemptClose(xmlProducer::close) : null;
            Exception txError = txSession != null ? CommonUtils.attemptClose(txSession::close) : null;
            if (producerError != null || txError != null) {
                throw producerError != null ? producerError : txError;
            }
        }));
        firstError = firstError == null ? closeError : firstError;
        if (session != null) {
            Exception e = CommonUtils.attemptClose(session::closeSession);
            firstError = firstError == null ? e : firstError;
        }

        // Mark as closed and clear native data regardless of partial failures above.
        producer.addNativeData(NATIVE_CLOSED, true);
        producer.addNativeData(NATIVE_PRODUCER, null);
        producer.addNativeData(NATIVE_TX_SESSION, null);
        producer.addNativeData(NATIVE_SESSION, null);
        producer.addNativeData(NATIVE_PUBLISH_ACK_TRACKER, null);

        if (tracker != null) {
            tracker.markClosed();
        }

        SolaceSessionEventHandler.markDisconnected(producer);
        SolaceEventObserver.of(producer).closed();

        if (firstError != null) {
            SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_CLOSE);
            return CommonUtils.createError("Failed to close producer", firstError);
        }
        if (drainResult != null && drainResult.unconfirmedCount() > 0) {
            SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_CLOSE);
            return CommonUtils.createError(String.format(
                    "Timed out waiting for publish acknowledgements; %d message(s) remain unconfirmed",
                    drainResult.unconfirmedCount()));
        }
        if (drainResult != null && drainResult.rejectedCount() > 0) {
            SolaceMetricsUtil.reportProducerError(producer, ERROR_TYPE_CLOSE);
            return CommonUtils.createError(String.format(
                    "%d guaranteed publish(es) were rejected before close: %s",
                    drainResult.rejectedCount(), drainResult.firstRejection()));
        }

        SolaceMetricsUtil.reportProducerClose(producer);
        return null;
    }

    /**
     * Factory method to create Destination sealed interface from BMap. Detects Queue vs Topic based on which field is
     * present.
     *
     * @param destinationMap the Ballerina destination map
     * @return Topic or Queue destination
     */
    private static Destination createDestinationFromMap(BMap<BString, Object> destinationMap) {
        if (destinationMap.containsKey(QUEUE_NAME_KEY)) {
            return new Queue(destinationMap);
        } else if (destinationMap.containsKey(TOPIC_NAME_KEY)) {
            return new Topic(destinationMap);
        }
        throw new IllegalArgumentException("Destination must have 'queueName' or 'topicName' field");
    }

    /**
     * Counts a producer-level failure and returns the error.
     */
    private static BError reportProducerFailure(BObject producer, String errorType, String errorMessage) {
        SolaceMetricsUtil.reportProducerError(producer, errorType);
        return CommonUtils.createError(errorMessage);
    }

    private static String getDestinationName(BMap<BString, Object> destinationMap) {
        if (destinationMap == null || destinationMap.isEmpty()) {
            return UNKNOWN;
        }
        Object queueName = destinationMap.get(QUEUE_NAME_KEY);
        if (queueName instanceof BString bStr) {
            return nameOrUnknown(bStr);
        }
        Object topicName = destinationMap.get(TOPIC_NAME_KEY);
        if (topicName instanceof BString bStr) {
            return nameOrUnknown(bStr);
        }
        return UNKNOWN;
    }

    private static String nameOrUnknown(BString name) {
        String value = name.getValue();
        return value.isBlank() ? UNKNOWN : value;
    }

    private static String getDestinationKind(BMap<BString, Object> destinationMap) {
        if (destinationMap == null || destinationMap.isEmpty()) {
            return UNKNOWN;
        }
        if (destinationMap.containsKey(QUEUE_NAME_KEY)) {
            return DESTINATION_KIND_QUEUE;
        }
        if (destinationMap.containsKey(TOPIC_NAME_KEY)) {
            return DESTINATION_KIND_TOPIC;
        }
        return UNKNOWN;
    }

    /**
     * Reads the message's delivery mode for tagging.
     */
    private static String getDeliveryMode(BMap<BString, Object> message) {
        if (message == null) {
            return UNKNOWN;
        }
        Object mode = message.get(DELIVERY_MODE_KEY);
        return mode instanceof BString bStr ? nameOrUnknown(bStr) : UNKNOWN;
    }

    private static int getPayloadSize(BMap<BString, Object> message) {
        if (message == null) {
            return 0;
        }
        Object payload = message.get(PAYLOAD_KEY);
        if (payload instanceof BArray arr) {
            return arr.size();
        }
        if (payload instanceof BString str) {
            return str.getValue().getBytes(StandardCharsets.UTF_8).length;
        }
        return 0;
    }
}
