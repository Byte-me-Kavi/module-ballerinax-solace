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

import com.solacesystems.jcsmp.JCSMPFlowTransportException;
import com.solacesystems.jcsmp.JCSMPTransportException;
import com.solacesystems.jcsmp.StaleSessionException;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;

import java.nio.charset.StandardCharsets;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.Map;

import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;

/**
 * Records the {@code event_*} metrics of one producer, consumer, listener or listener service. It is kept in the
 * Ballerina object's native data; {@link #of(BObject)} returns an observer that records nothing when there is none.
 */
public final class SolaceEventObserver {

    private static final String NATIVE_DATA_KEY = "SolaceEventObserver";
    private static final String TEMPORARY_QUEUE_PREFIX = "#P2P/QTMP";
    private static final String P2P_PREFIX = "#P2P/";
    private static final int MAX_CAUSE_DEPTH = 10;
    private static final SolaceEventObserver DISABLED = new SolaceEventObserver(false,
            SolaceEventConstants.TYPE_CLIENT, null, null, null, null, Settlement.NONE);

    /**
     * Who settles a received message, which decides whether it is in flight and when it counts as settled.
     */
    public enum Settlement {
        /** Direct messages: the broker keeps no state, so there is nothing to settle. */
        NONE,
        /** The API acknowledges each message as it is delivered (a consumer in AUTO_ACK mode). */
        ON_DELIVERY,
        /** The application, or the listener on its behalf, acknowledges or rejects each message. */
        EXPLICIT,
        /** A commit or rollback of the transacted session settles every message received in it. */
        TRANSACTED
    }

    private enum LinkState { NEW, UP, DOWN, CLOSED }

    private final boolean enabled;
    private final String type;
    private final String serverAddress;
    private final String serverPort;
    private final String destination;
    private final String destinationName;
    private final String destinationKind;
    private final String consumerGroup;
    private final Settlement settlement;
    // The observer that keeps the link state of the session: itself, the observer that watched the session before
    // the destination was known, or the listener's for a service attached to it
    private final SolaceEventObserver linkOwner;
    // Whether closing this observer closes the session's link: not for a service, whose listener owns the session
    private final boolean closesLink;

    private LinkState linkState = LinkState.NEW;

    // Messages taken from the broker and not settled yet, by identity (JCSMP messages do not define equality), with
    // their in-progress kind: buffered while a listener's dispatcher holds them, inflight once handed to the
    // application
    private final Map<XMLMessage, String> unsettled = new IdentityHashMap<>();
    // Messages whose ack or nack is in progress, with their kind: a close leaves them to report their own outcome
    private final Map<XMLMessage, String> settling = new IdentityHashMap<>();
    // Guards unsettled, settling and closed, so a message received while the client closes is either drained or not
    // tracked
    private final Object trackingLock = new Object();
    private boolean closed = false;

    SolaceEventObserver(boolean enabled, String type, String url, String destinationName, String destinationKind,
                        String consumerGroup, Settlement settlement) {
        this.enabled = enabled;
        this.type = type;
        String[] server = parseServer(url);
        this.serverAddress = server[0];
        this.serverPort = server[1];
        this.destinationName = isBlank(destinationName) ? NONE : destinationName;
        this.destination = destinationTemplate(destinationName);
        this.destinationKind = destinationKind == null ? NONE : destinationKind;
        this.consumerGroup = isBlank(consumerGroup) ? NONE : consumerGroup;
        this.settlement = settlement;
        this.linkOwner = this;
        this.closesLink = true;
    }

    /**
     * Creates the observer of a client's session. A producer keeps it: it sends to any destination, so it has none
     * of its own. A consumer replaces it with {@link #withDestination} once its destination is resolved.
     */
    public static SolaceEventObserver forClient(String url) {
        return new SolaceEventObserver(isObserved(), SolaceEventConstants.TYPE_CLIENT, url, null, null, null,
                Settlement.NONE);
    }

    /**
     * Creates the observer of a listener, which owns the session its services share.
     */
    public static SolaceEventObserver forListener(String url) {
        return new SolaceEventObserver(isObserved(), SolaceEventConstants.TYPE_LISTENER, url, null, null, null,
                Settlement.NONE);
    }

    /**
     * Creates the observer of a service attached to a listener. Its link is the listener's session, which the
     * service does not close.
     */
    public SolaceEventObserver forService(String destinationName, String destinationKind, String consumerGroup,
                                          Settlement settlement) {
        return forDestination(destinationName, destinationKind, consumerGroup, settlement, false);
    }

    /**
     * Creates the observer of a client once its destination is known. It moves and closes the link of this
     * observer, which watched the session while the destination was being resolved.
     */
    public SolaceEventObserver withDestination(String destinationName, String destinationKind, String consumerGroup,
                                               Settlement settlement) {
        return forDestination(destinationName, destinationKind, consumerGroup, settlement, true);
    }

    private SolaceEventObserver forDestination(String destinationName, String destinationKind, String consumerGroup,
                                               Settlement settlement, boolean closesLink) {
        return new SolaceEventObserver(enabled, type, serverAddress, serverPort,
                isBlank(destinationName) ? NONE : destinationName, destinationKind == null ? NONE : destinationKind,
                isBlank(consumerGroup) ? NONE : consumerGroup, settlement, linkOwner, closesLink);
    }

    private SolaceEventObserver(boolean enabled, String type, String serverAddress, String serverPort,
                                String destinationName, String destinationKind, String consumerGroup,
                                Settlement settlement, SolaceEventObserver linkOwner, boolean closesLink) {
        this.enabled = enabled;
        this.type = type;
        this.serverAddress = serverAddress;
        this.serverPort = serverPort;
        this.destinationName = destinationName;
        this.destination = destinationTemplate(destinationName);
        this.destinationKind = destinationKind;
        this.consumerGroup = consumerGroup;
        this.settlement = settlement;
        this.linkOwner = linkOwner;
        this.closesLink = closesLink;
    }

    /**
     * Attaches this observer to the Ballerina object that owns the session and registers its link at 0, so the
     * liveness check reads 0 instead of no data.
     */
    public void attach(BObject object) {
        if (enabled && closesLink) {
            SolaceEventMetricsUtil.reportLinksActive(context(), 0);
        }
        shareWith(object);
    }

    /**
     * Attaches this observer to another Ballerina object, such as the Caller of a listener service.
     */
    public void shareWith(BObject object) {
        if (object != null) {
            object.addNativeData(NATIVE_DATA_KEY, this);
        }
    }

    /**
     * Returns the observer attached to a Ballerina object, or one that records nothing.
     */
    public static SolaceEventObserver of(BObject object) {
        Object observer = object == null ? null : object.getNativeData(NATIVE_DATA_KEY);
        return observer instanceof SolaceEventObserver solaceEventObserver ? solaceEventObserver : DISABLED;
    }

    private static boolean isObserved() {
        return SolaceEventMetricsUtil.metricsEnabled();
    }

    String getType() {
        return type;
    }

    String getServerAddress() {
        return serverAddress;
    }

    String getServerPort() {
        return serverPort;
    }

    String getDestination() {
        return destination;
    }

    String getDestinationName() {
        return destinationName;
    }

    String getDestinationKind() {
        return destinationKind;
    }

    String getConsumerGroup() {
        return consumerGroup;
    }

    Settlement getSettlement() {
        return settlement;
    }

    private boolean isListener() {
        return SolaceEventConstants.TYPE_LISTENER.equals(type);
    }

    private String handlerName() {
        return isListener() ? SolaceEventConstants.HANDLER_ON_MESSAGE : NONE;
    }

    /**
     * Records one message sent, or not sent, to a destination.
     *
     * @param bytes the payload size of the message sent, see {@link #payloadSize(XMLMessage)}
     */
    public void published(String destinationName, String destinationKind, boolean success, long bytes) {
        if (!enabled) {
            return;
        }
        String template = destinationTemplate(destinationName);
        String kind = destinationKind == null ? NONE : destinationKind;
        SolaceEventMetricsUtil.reportEventStage(eventContext(template, kind, SolaceEventConstants.STAGE_PUBLISHED),
                SolaceEventConstants.STAGE_PUBLISHED,
                success ? SolaceEventConstants.OUTCOME_SUCCESS : SolaceEventConstants.OUTCOME_FAILURE, NONE, NONE, 1);
        if (success) {
            SolaceEventMetricsUtil.reportBytesTransferred(new SolaceEventObserverContext(type, serverAddress,
                    serverPort, template, kind), SolaceEventConstants.DIRECTION_OUTBOUND, bytes);
        }
    }

    /**
     * Records one message a client received. It stays in flight until it is settled, unless the API acknowledges it
     * on delivery or the broker keeps no state for it.
     */
    public void received(XMLMessage message) {
        received(message, false);
    }

    /**
     * Records one message arriving.
     *
     * @param buffered whether the connector holds the message before handing it to the application, as a listener's
     *                 dispatcher queue does; it is buffered until {@link #dispatched}
     */
    public void received(XMLMessage message, boolean buffered) {
        if (!enabled || message == null) {
            return;
        }
        SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_RECEIVED),
                SolaceEventConstants.STAGE_RECEIVED, SolaceEventConstants.OUTCOME_SUCCESS, NONE, NONE, 1);
        SolaceEventMetricsUtil.reportBytesTransferred(destinationContext(), SolaceEventConstants.DIRECTION_INBOUND,
                payloadSize(message));
        if (buffered) {
            // Held by the connector until dispatched; a direct message is tracked too, though never settled
            track(message, SolaceEventConstants.INPROGRESS_BUFFERED);
            return;
        }
        switch (settlement) {
            case ON_DELIVERY -> SolaceEventMetricsUtil.reportEventStage(
                    eventContext(SolaceEventConstants.STAGE_SETTLED), SolaceEventConstants.STAGE_SETTLED,
                    SolaceEventConstants.OUTCOME_ACCEPTED, NONE, handlerName(), 1);
            case EXPLICIT, TRANSACTED -> track(message, SolaceEventConstants.INPROGRESS_INFLIGHT);
            default -> {
                // Direct messages are never settled
            }
        }
    }

    /**
     * Records a buffered message leaving the listener's dispatcher queue for the application: it is in flight until
     * settled, or, for a direct message, finished.
     */
    public void dispatched(XMLMessage message) {
        if (!enabled || message == null) {
            return;
        }
        boolean moved = false;
        boolean finished = false;
        synchronized (trackingLock) {
            if (SolaceEventConstants.INPROGRESS_BUFFERED.equals(unsettled.get(message))) {
                if (settlement == Settlement.NONE) {
                    unsettled.remove(message);
                    finished = true;
                } else {
                    unsettled.put(message, SolaceEventConstants.INPROGRESS_INFLIGHT);
                    moved = true;
                }
            }
        }
        if (moved || finished) {
            reportInProgress(SolaceEventConstants.INPROGRESS_BUFFERED, -1);
        }
        if (moved) {
            reportInProgress(SolaceEventConstants.INPROGRESS_INFLIGHT, 1);
        }
    }

    void track(XMLMessage message) {
        track(message, SolaceEventConstants.INPROGRESS_INFLIGHT);
    }

    private void track(XMLMessage message, String kind) {
        synchronized (trackingLock) {
            if (closed || unsettled.size() >= SolaceEventConstants.MAX_TRACKED_MESSAGES
                    || unsettled.put(message, kind) != null) {
                return;
            }
        }
        reportInProgress(kind, 1);
    }

    // The kind the message was tracked as, or null when it was not tracked
    private String untrack(XMLMessage message) {
        synchronized (trackingLock) {
            return unsettled.remove(message);
        }
    }

    /**
     * Records the time taken to bind a received payload to the handler's type.
     */
    public void bound(long startNanos, Throwable error) {
        if (!enabled) {
            return;
        }
        SolaceEventMetricsUtil.reportDatabindingDuration(destinationContext(), handlerName(), errorType(error),
                seconds(startNanos));
    }

    /**
     * Records a message the connector could not give to the application because its payload could not be read.
     *
     * @param outcome the outcome the connector settled it with, or {@code null} when the connector cannot settle it
     *                (a direct message, or one in a transaction that the next commit or rollback settles)
     * @param error   the failure of that settlement, or {@code null}
     */
    public void undelivered(XMLMessage message, String outcome, Throwable error) {
        if (!enabled || message == null) {
            return;
        }
        if (outcome == null) {
            SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_RECEIVED),
                    SolaceEventConstants.STAGE_RECEIVED, SolaceEventConstants.OUTCOME_SKIPPED,
                    SolaceEventConstants.REASON_VALIDATION_FAILED, NONE, 1);
            return;
        }
        settle(message, outcome, SolaceEventConstants.OUTCOME_REJECTED.equals(outcome)
                ? SolaceEventConstants.REASON_VALIDATION_FAILED : NONE, error);
    }

    /**
     * Marks a message whose ack or nack is about to run. A close that happens meanwhile does not release it: the
     * settlement reports its own outcome when it finishes, through {@link #settled} or {@link #autoSettled}.
     */
    public void settling(XMLMessage message) {
        // Only an explicit ack or nack settles a message; in a transaction the commit or rollback does
        if (!enabled || message == null || settlement != Settlement.EXPLICIT) {
            return;
        }
        synchronized (trackingLock) {
            String kind = unsettled.remove(message);
            if (kind != null) {
                settling.put(message, kind);
            }
        }
    }

    /**
     * Records the outcome of an ack or nack the application made. A failed settlement leaves the message with the
     * broker, which delivers it again, so it counts as released.
     *
     * @return the outcome recorded, or {@code null} when none was
     */
    public String settled(XMLMessage message, String outcome, Throwable error) {
        if (!enabled || message == null || settlement != Settlement.EXPLICIT) {
            return null;
        }
        return settle(message, outcome, NONE, error);
    }

    /**
     * Records an ack or nack whose strand was cancelled while it waited. If the call completed without an error its
     * outcome stands; otherwise the message stays with the broker and counts as released.
     *
     * @param message the message marked with {@link #settling}, or {@code null} when it was not reached
     */
    public void settledOnCancel(XMLMessage message, String outcome, boolean taskCompleted, Object taskResult,
                                Throwable cancellation) {
        if (message == null) {
            return;
        }
        settled(message, outcome, taskCompleted && !(taskResult instanceof BError) ? null : cancellation);
    }

    private String settle(XMLMessage message, String outcome, String reason, Throwable error) {
        String kind;
        boolean afterClose;
        synchronized (trackingLock) {
            // The message is in at most one of the maps
            kind = unsettled.remove(message);
            if (kind == null) {
                kind = settling.remove(message);
            }
            afterClose = closed;
        }
        boolean tracked = kind != null;
        if (!tracked && afterClose) {
            // Closing released this message before its settlement started, so the release is its only outcome
            return null;
        }
        String recorded = null;
        if (error == null) {
            recorded = outcome;
            SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_SETTLED),
                    SolaceEventConstants.STAGE_SETTLED, outcome, reason, handlerName(), 1);
        } else if (tracked) {
            // An untracked message was settled before, so this failure is not a second outcome for it
            recorded = SolaceEventConstants.OUTCOME_RELEASED;
            SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_SETTLED),
                    SolaceEventConstants.STAGE_SETTLED, SolaceEventConstants.OUTCOME_RELEASED,
                    SolaceEventConstants.REASON_ACK_FAILED, handlerName(), 1);
        }
        if (tracked) {
            reportInProgress(kind, -1);
        }
        return recorded;
    }

    /**
     * Records a settlement the listener makes on its own in AUTO_ACK mode, which the runtime does not time.
     *
     * @return the outcome recorded, or {@code null} when none was
     */
    public String autoSettled(XMLMessage message, String outcome, String reason, long startNanos, Throwable error) {
        if (!enabled || message == null) {
            return null;
        }
        // operation.type names the call made: ackMessage() for an accepted message, settle() otherwise
        SolaceEventMetricsUtil.reportInternalOperationDuration(destinationContext(),
                SolaceEventConstants.OUTCOME_ACCEPTED.equals(outcome) ? SolaceEventConstants.OPERATION_ACK
                        : SolaceEventConstants.OPERATION_NACK, errorType(error), seconds(startNanos));
        return settle(message, outcome, reason, error);
    }

    /**
     * Records a message settled by the commit or rollback of the transaction it was received in.
     */
    void settledInTransaction(XMLMessage message, String outcome, String reason) {
        if (!enabled || message == null || settlement != Settlement.TRANSACTED) {
            return;
        }
        String kind = untrack(message);
        if (kind == null) {
            return;
        }
        SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_SETTLED),
                SolaceEventConstants.STAGE_SETTLED, outcome, reason, handlerName(), 1);
        reportInProgress(kind, -1);
    }

    /**
     * Records a message whose transaction ended with an unknown result: the broker may or may not have committed it,
     * so it leaves the in-progress count without a settlement outcome.
     */
    void settlementUnknown(XMLMessage message) {
        if (!enabled || message == null || settlement != Settlement.TRANSACTED) {
            return;
        }
        String kind = untrack(message);
        if (kind != null) {
            reportInProgress(kind, -1);
        }
    }

    /**
     * Records the client, listener or service being closed. Unsettled messages go back to the broker, and the
     * session of a client or listener is no longer a link. A message whose ack or nack is in progress is left to
     * report its own outcome.
     *
     * @return the number of messages counted as released
     */
    public int closed() {
        if (!enabled) {
            return 0;
        }
        int buffered = 0;
        int inflight = 0;
        synchronized (trackingLock) {
            closed = true;
            for (String kind : unsettled.values()) {
                if (SolaceEventConstants.INPROGRESS_BUFFERED.equals(kind)) {
                    buffered++;
                } else {
                    inflight++;
                }
            }
            unsettled.clear();
        }
        // A direct message has no settlement: it leaves the buffer without an outcome
        int released = settlement == Settlement.NONE ? 0 : buffered + inflight;
        SolaceEventMetricsUtil.reportEventStage(eventContext(SolaceEventConstants.STAGE_SETTLED),
                SolaceEventConstants.STAGE_SETTLED, SolaceEventConstants.OUTCOME_RELEASED, NONE, handlerName(),
                released);
        reportInProgress(SolaceEventConstants.INPROGRESS_BUFFERED, -buffered);
        reportInProgress(SolaceEventConstants.INPROGRESS_INFLIGHT, -inflight);
        if (closesLink) {
            linkOwner.linkClosed();
        }
        return released;
    }

    int inflight() {
        synchronized (trackingLock) {
            return unsettled.size() + settling.size();
        }
    }

    // A delta, not a value: several clients on one destination share the series
    private void reportInProgress(String kind, int delta) {
        if (delta == 0) {
            return;
        }
        SolaceEventObserverContext observerContext = destinationContext();
        observerContext.addTag(SolaceEventConstants.TAG_CONSUMER_GROUP, consumerGroup);
        observerContext.addTag(SolaceEventConstants.TAG_DESTINATION_PARTITION, NONE);
        SolaceEventMetricsUtil.reportInProgress(observerContext, kind, delta);
    }

    /**
     * Moves the link of the session up or down. A service attached to a listener moves the listener's link.
     */
    public void linkState(boolean up) {
        if (linkOwner != this) {
            linkOwner.linkState(up);
            return;
        }
        synchronized (this) {
            if (!enabled || linkState == LinkState.CLOSED) {
                return;
            }
            if (up && linkState != LinkState.UP) {
                SolaceEventMetricsUtil.reportLinksActive(context(), 1);
                linkState = LinkState.UP;
            } else if (!up && linkState == LinkState.UP) {
                SolaceEventMetricsUtil.reportLinksActive(context(), -1);
                linkState = LinkState.DOWN;
            }
        }
    }

    /**
     * Judges the link from a failed operation: it is down only when the failure says the broker is unreachable.
     */
    public void failed(Throwable error) {
        if (isBrokerUnreachable(error)) {
            linkState(false);
        }
    }

    private synchronized void linkClosed() {
        if (!enabled || linkState == LinkState.CLOSED) {
            return;
        }
        if (linkState == LinkState.UP) {
            SolaceEventMetricsUtil.reportLinksActive(context(), -1);
        }
        linkState = LinkState.CLOSED;
    }

    /**
     * Wraps a blocking call that reaches the broker, such as a send, commit or rollback, so that its result moves the
     * link. It is judged here, where the JCSMP exception is still available: the connector's errors keep only its
     * message.
     */
    public CommonUtils.RunnableWithException reachingBroker(CommonUtils.RunnableWithException task) {
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                failed(e);
                throw e;
            }
            linkState(true);
        };
    }

    /**
     * Wraps a blocking call that JCSMP only queues locally, such as an ack or a settle, which are sent to the broker
     * in batches. Its success says nothing about the link, so only its failure is judged.
     */
    public CommonUtils.RunnableWithException queuedLocally(CommonUtils.RunnableWithException task) {
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                failed(e);
                throw e;
            }
        };
    }

    private SolaceEventObserverContext context() {
        return new SolaceEventObserverContext(type, serverAddress, serverPort);
    }

    private SolaceEventObserverContext destinationContext() {
        return new SolaceEventObserverContext(type, serverAddress, serverPort, destination, destinationKind);
    }

    private SolaceEventObserverContext eventContext(String stage) {
        return eventContext(destination, destinationKind, stage);
    }

    private SolaceEventObserverContext eventContext(String template, String kind, String stage) {
        SolaceEventObserverContext observerContext = new SolaceEventObserverContext(type, serverAddress, serverPort,
                template, kind);
        observerContext.addTag(SolaceEventConstants.TAG_CONSUMER_GROUP,
                SolaceEventConstants.STAGE_PUBLISHED.equals(stage) ? NONE : consumerGroup);
        // Solace has no partitions a client can see; partitioned queues are internal to the broker
        observerContext.addTag(SolaceEventConstants.TAG_DESTINATION_PARTITION, NONE);
        return observerContext;
    }

    /**
     * Adds the standard tags to the runtime's observer context of a handler run or client call, so the runtime's
     * own metrics can be filtered like the {@code event_*} metrics.
     */
    public void tagRuntimeContext(ObserverContext context, String destinationName) {
        if (context == null) {
            return;
        }
        context.addTag(SolaceEventConstants.TAG_MODULE, SolaceEventConstants.MODULE_SOLACE);
        context.addTag(SolaceEventConstants.TAG_PROTOCOL, SolaceEventConstants.PROTOCOL_SMF);
        context.addTag(SolaceEventConstants.TAG_TYPE, type);
        context.addTag(SolaceEventConstants.TAG_DESTINATION_TEMPLATE,
                destinationName == null ? destination : destinationTemplate(destinationName));
        String instanceUrl = SolaceEventMetricsUtil.getInstanceUrl();
        if (instanceUrl != null) {
            context.addTag(SolaceEventConstants.TAG_INSTANCE_URL, instanceUrl);
        }
    }

    /**
     * Tags the observer context of the client call running now and returns it, or {@code null} when the call is
     * not observed. A context is never created here.
     *
     * @param destinationName the destination of this call, or {@code null} for the observer's own
     */
    ObserverContext tagRuntimeCall(Environment env, String destinationName) {
        if (!ObserveUtils.isObservabilityEnabled()) {
            return null;
        }
        try {
            ObserverContext context = ObserveUtils.getObserverContextOfCurrentFrame(env);
            tagRuntimeContext(context, destinationName);
            return context;
        } catch (Throwable t) {
            return null;
        }
    }

    private static double seconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    /**
     * The payload size of a message, the same on both sides of the broker: the UTF-8 bytes of a text message's text
     * (JCSMP carries it SDT-encoded, a few bytes longer), and the binary content plus the attachment otherwise.
     */
    public static long payloadSize(XMLMessage message) {
        if (message == null) {
            return 0;
        }
        try {
            if (message instanceof TextMessage textMessage) {
                String text = textMessage.getText();
                return text == null ? 0 : text.getBytes(StandardCharsets.UTF_8).length;
            }
            return (long) message.getContentLength() + message.getAttachmentContentLength();
        } catch (Throwable t) {
            return 0;
        }
    }

    static String errorType(Throwable error) {
        if (error == null) {
            return NONE;
        }
        if (error instanceof BError bError) {
            String name = TypeUtils.getType(bError).getName();
            return name == null || name.isEmpty() ? SolaceEventConstants.OTHER_ERROR : name;
        }
        String name = error.getClass().getSimpleName();
        return name.isEmpty() ? SolaceEventConstants.OTHER_ERROR : name;
    }

    /**
     * Whether a failure says the session cannot reach the broker: a transport failure or a stale session anywhere in
     * the cause chain. A flow's own transport failure unbinds one flow, not the session, and an error answer from the
     * broker proves it was reachable.
     */
    static boolean isBrokerUnreachable(Throwable error) {
        Throwable cause = error;
        for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (cause instanceof JCSMPFlowTransportException) {
                return false;
            }
            if (cause instanceof JCSMPTransportException || cause instanceof StaleSessionException) {
                return true;
            }
            cause = cause.getCause();
        }
        return false;
    }

    /**
     * The low-cardinality name of a destination: temporary queues and other broker-generated {@code #P2P} names are
     * templated, and an unnamed destination is {@code none}.
     */
    static String destinationTemplate(String destinationName) {
        if (isBlank(destinationName) || NONE.equals(destinationName)
                || SolaceObservabilityConstants.UNKNOWN.equals(destinationName)) {
            return NONE;
        }
        if (destinationName.startsWith(TEMPORARY_QUEUE_PREFIX)) {
            return TEMPORARY_QUEUE_PREFIX + "/*";
        }
        if (destinationName.startsWith(P2P_PREFIX)) {
            return P2P_PREFIX + "*";
        }
        return destinationName;
    }

    /**
     * Returns the lower-cased host and the port of the first broker in a JCSMP host list such as
     * {@code tcps://user@broker:55443,tcp://backup}. The scheme gives the default port; credentials are dropped.
     */
    static String[] parseServer(String url) {
        if (isBlank(url)) {
            return new String[]{NONE, NONE};
        }
        String host = url.trim();
        int comma = host.indexOf(',');
        if (comma >= 0) {
            host = host.substring(0, comma).trim();
        }
        String port = SolaceEventConstants.PORT_SMF;
        int scheme = host.indexOf("://");
        if (scheme >= 0) {
            port = defaultPort(host.substring(0, scheme).toLowerCase(Locale.ROOT));
            host = host.substring(scheme + 3);
        }
        int slash = host.indexOf('/');
        if (slash >= 0) {
            host = host.substring(0, slash);
        }
        int at = host.lastIndexOf('@');
        if (at >= 0) {
            host = host.substring(at + 1);
        }
        if (host.startsWith("[")) {
            int close = host.indexOf(']');
            if (close > 0) {
                String rest = host.substring(close + 1);
                host = host.substring(1, close);
                if (rest.startsWith(":") && rest.length() > 1) {
                    port = rest.substring(1);
                }
            }
        } else {
            int colon = host.lastIndexOf(':');
            if (colon > 0 && host.indexOf(':') == colon) {
                port = host.substring(colon + 1);
                host = host.substring(0, colon);
            }
        }
        return host.isEmpty() ? new String[]{NONE, NONE} : new String[]{host.toLowerCase(Locale.ROOT), port};
    }

    private static String defaultPort(String scheme) {
        return switch (scheme) {
            case "tcps" -> SolaceEventConstants.PORT_SMF_TLS;
            case "ws", "http" -> SolaceEventConstants.PORT_HTTP;
            case "wss", "https" -> SolaceEventConstants.PORT_HTTPS;
            default -> SolaceEventConstants.PORT_SMF;
        };
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
