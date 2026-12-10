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

import com.solacesystems.jcsmp.ReplicationGroupMessageId;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.lib.solace.ModuleUtils;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.opentelemetry.api.trace.StatusCode;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;

/**
 * Tags the runtime's spans of Solace calls and handler runs with the standard tags, links them to the messages they
 * concern, and starts the spans of work no Ballerina call covers. Trace context propagation itself is done by
 * {@link SolaceTracingUtil}, as before.
 */
public final class SolaceEventTracingUtil {

    private static final Logger LOGGER = Logger.getLogger(SolaceEventTracingUtil.class.getName());

    private static final String TRACEPARENT = "traceparent";
    private static final List<String> TRACE_HEADERS = List.of(TRACEPARENT, "tracestate", "baggage");
    // The span that handed a message out, kept on its message record: a trace context map for a receive span, or the
    // observer context of a handler run, whose span exists only once the runtime starts it
    private static final String NATIVE_SPAN_CONTEXT = "SolaceSpanContext";

    private SolaceEventTracingUtil() {
    }

    /**
     * Tags the client call running now with the observer's destination and returns its observer context. Call it
     * before the call yields, as the context belongs to the calling strand.
     */
    public static ObserverContext startCall(Environment env, SolaceEventObserver observer) {
        return startCall(env, observer, null, null);
    }

    /**
     * Tags the client call running now with the destination it sends to and returns its observer context.
     */
    public static ObserverContext startCall(Environment env, SolaceEventObserver observer, String destinationName,
                                            String destinationKind) {
        ObserverContext context = observer.tagRuntimeCall(env, destinationName);
        BSpan span = spanOf(context);
        if (span != null) {
            try {
                Map<String, String> tags = standardSpanTags(observer);
                if (destinationName != null) {
                    putIfPresent(tags, SolaceEventConstants.TAG_DESTINATION_NAME, destinationName);
                    putIfPresent(tags, SolaceEventConstants.TAG_DESTINATION_KIND, destinationKind);
                }
                span.addTags(tags);
            } catch (Throwable t) {
                LOGGER.log(Level.FINE, "Failed to tag a Solace call", t);
            }
        }
        return context;
    }

    /**
     * Returns the trace context of the span of a call, for a transaction to link to, or {@code null}.
     */
    public static Map<String, String> traceContextOf(ObserverContext context) {
        BSpan span = spanOf(context);
        if (span == null) {
            return null;
        }
        try {
            return span.extractContextAsHttpHeaders();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to read the trace context of a Solace call", t);
            return null;
        }
    }

    /**
     * Tags the span of a send with the message it sent. Read after the send: JCSMP stamps the sender timestamp and
     * sequence number while sending.
     *
     * @return the trace context of the send span, for a transaction to link to, or {@code null}
     */
    public static Map<String, String> tracePublish(ObserverContext context, XMLMessage message) {
        BSpan span = spanOf(context);
        if (span == null || message == null) {
            return null;
        }
        try {
            Map<String, String> tags = new HashMap<>();
            tags.put(SolaceEventConstants.TAG_EVENT_SIZE, String.valueOf(SolaceEventObserver.payloadSize(message)));
            putIfPresent(tags, SolaceEventConstants.TAG_EVENT_ID, message.getApplicationMessageId());
            putIfPresent(tags, SolaceEventConstants.TAG_EVENT_CORRELATION_ID, message.getCorrelationId());
            Long senderTimestamp = message.getSenderTimestamp();
            if (senderTimestamp != null) {
                tags.put(SolaceEventConstants.TAG_EVENT_CREATED, String.valueOf(senderTimestamp));
            }
            Long sequenceNumber = message.getSequenceNumber();
            if (sequenceNumber != null) {
                tags.put(SolaceEventConstants.TAG_EVENT_POSITION, String.valueOf(sequenceNumber));
            }
            span.addTags(tags);
            return span.extractContextAsHttpHeaders();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace publish", t);
            return null;
        }
    }

    /**
     * Tags the span of a receive call with the message it returned and links it to the span that published the
     * message: the receive span has its own parent, the caller's code. The receive span is kept on the record, so
     * the message's settlement can link to it.
     *
     * @return the trace context of the receive span, for a transaction to link to, or {@code null}
     */
    public static Map<String, String> traceReceive(ObserverContext context, XMLMessage message,
                                                   BMap<BString, Object> record) {
        BSpan span = spanOf(context);
        if (span == null || message == null) {
            return null;
        }
        try {
            span.addTags(deliveryTags(message));
            Map<String, String> publishContext = traceHeadersOf(message);
            if (!publishContext.isEmpty()) {
                new SolaceSpanLink(publishContext, linkAttributes(message)).addTo(span);
            }
            Map<String, String> receiveContext = span.extractContextAsHttpHeaders();
            if (record != null) {
                record.addNativeData(NATIVE_SPAN_CONTEXT, receiveContext);
            }
            return receiveContext;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace receive", t);
            return null;
        }
    }

    /**
     * Tags the span of an ack or nack and links it to the span that published the message and to the span that
     * handed it out, unless one of them is already its parent.
     */
    public static void traceSettlement(ObserverContext context, String outcome, XMLMessage message,
                                       BMap<BString, Object> record) {
        BSpan span = spanOf(context);
        if (span == null) {
            return;
        }
        try {
            Map<String, String> tags = new HashMap<>();
            tags.put(SolaceEventConstants.TAG_EVENT_STAGE, SolaceEventConstants.STAGE_SETTLED);
            tags.put(SolaceEventConstants.TAG_EVENT_OUTCOME, outcome);
            if (message != null) {
                tags.putAll(identityTags(message));
            }
            span.addTags(tags);
            Map<String, String> parentContext = traceContextOfParent(context);
            if (message != null) {
                Map<String, String> publishContext = traceHeadersOf(message);
                if (!publishContext.isEmpty() && !SolaceSpanLink.sameSpan(publishContext, parentContext)) {
                    new SolaceSpanLink(publishContext, linkAttributes(message)).addTo(span);
                }
            }
            Map<String, String> handOutContext = spanContextOf(record);
            if (!handOutContext.isEmpty() && !SolaceSpanLink.sameSpan(handOutContext, parentContext)) {
                new SolaceSpanLink(handOutContext, message == null ? Map.of() : linkAttributes(message))
                        .addTo(span);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace settlement", t);
        }
    }

    /**
     * Tags the span of a commit or rollback with its outcome and the number of operations it ended, and links it to
     * the span of each of them.
     *
     * @param reason why a commit rolled back, or {@code null}
     */
    public static void traceTransaction(ObserverContext context, String outcome, String reason,
                                        SolaceTransactionTrace.Ended ended) {
        BSpan span = spanOf(context);
        if (span == null || ended == null) {
            return;
        }
        try {
            Map<String, String> tags = new HashMap<>();
            tags.put(SolaceEventConstants.TAG_EVENT_OUTCOME, outcome);
            tags.put(SolaceEventConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(ended.operations()));
            putIfPresent(tags, SolaceEventConstants.TAG_EVENT_OUTCOME_REASON, reason);
            span.addTags(tags);
            Map<String, String> parentContext = traceContextOfParent(context);
            for (Object spanSource : ended.spanSources()) {
                Map<String, String> operationContext = spanContextOf(spanSource);
                if (!operationContext.isEmpty() && !SolaceSpanLink.sameSpan(operationContext, parentContext)) {
                    new SolaceSpanLink(operationContext, Map.of()).addTo(span);
                }
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a Solace transaction", t);
        }
    }

    /**
     * Creates the observer context of a listener handler run, for the strand properties under
     * {@link ObservabilityConstants#KEY_OBSERVER_CONTEXT}. With tracing on, the runtime starts the handler span from
     * it as a child of the span that published the message; with only metrics on, it tags the runtime's handler
     * metrics. The context is kept on the message record, so a settlement can link to the handler span.
     *
     * @param traceContext the publisher's trace context, as the connector reads it from the message properties
     * @return the context, or {@code null} when observability is off
     */
    public static ObserverContext createHandlerContext(SolaceEventObserver observer, String handlerName,
                                                       XMLMessage message, BMap<BString, Object> record,
                                                       Map<String, String> traceContext, String url, String vpn,
                                                       String destination, String destinationKind) {
        if (!ObserveUtils.isObservabilityEnabled()) {
            return null;
        }
        try {
            ObserverContext context;
            if (ObserveUtils.isTracingEnabled()) {
                Map<String, String> spanTags = standardSpanTags(observer);
                if (message != null) {
                    spanTags.putAll(deliveryTags(message));
                }
                // Span only: the runtime's handler metrics already carry the handler as src_function_name
                spanTags.put(SolaceEventConstants.TAG_HANDLER_NAME, handlerName);
                context = new SolaceDeliveryObserverContext(url, vpn, destination, destinationKind, traceContext,
                        spanTags);
            } else {
                context = new ObserverContext();
            }
            observer.tagRuntimeContext(context, null);
            if (record != null) {
                record.addNativeData(NATIVE_SPAN_CONTEXT, context);
            }
            return context;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to create the observer context of a Solace handler", t);
            return null;
        }
    }

    /**
     * Starts the span of a settlement the connector makes on its own: an AUTO_ACK settlement after the handler
     * returned, or the rejection of a message whose payload could not be read. Its parent is the handler or
     * {@code onError} run when there is one, otherwise the span that published the message.
     *
     * @return the span, to be finished with {@link #finishSpan(BSpan, boolean)}, or {@code null}
     */
    public static BSpan startSettleSpan(ObserverContext parentContext, SolaceEventObserver observer,
                                        String objectName, String action, String outcome, String reason,
                                        XMLMessage message) {
        if (!ObserveUtils.isTracingEnabled()) {
            return null;
        }
        try {
            BSpan parent = spanOf(parentContext);
            Map<String, String> publishContext = message == null ? Map.of() : traceHeadersOf(message);
            String operationName = operationName(objectName, action);
            BSpan span;
            if (parent != null) {
                String serviceName = parentContext.getServiceName();
                span = BSpan.start(parent, serviceName == null ? SolaceEventConstants.SERVICE_NAME : serviceName,
                        operationName, true);
            } else if (!publishContext.isEmpty()) {
                span = BSpan.start(publishContext, SolaceEventConstants.SERVICE_NAME, operationName, true);
            } else {
                // Nothing to attach the outcome to: a trace of one span would only add noise
                return null;
            }
            Map<String, String> tags = standardSpanTags(observer);
            tags.put(SolaceEventConstants.TAG_MODULE, SolaceEventConstants.MODULE_SOLACE);
            tags.put(SolaceEventConstants.TAG_PROTOCOL, SolaceEventConstants.PROTOCOL_SMF);
            tags.put(SolaceEventConstants.TAG_TYPE, observer.getType());
            tags.put(SolaceEventConstants.TAG_DESTINATION_TEMPLATE, observer.getDestination());
            tags.put(SolaceEventConstants.TAG_EVENT_STAGE, SolaceEventConstants.STAGE_SETTLED);
            tags.put(SolaceEventConstants.TAG_EVENT_OUTCOME, outcome);
            if (reason != null && !NONE.equals(reason)) {
                tags.put(SolaceEventConstants.TAG_EVENT_OUTCOME_REASON, reason);
            }
            if (message != null) {
                tags.putAll(identityTags(message));
            }
            span.addTags(tags);
            if (parent != null && !publishContext.isEmpty()
                    && !SolaceSpanLink.sameSpan(publishContext, parent.extractContextAsHttpHeaders())) {
                new SolaceSpanLink(publishContext, linkAttributes(message)).addTo(span);
            }
            return span;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to start the span of a Solace settlement", t);
            return null;
        }
    }

    /**
     * Finishes a span the connector started.
     */
    public static void finishSpan(BSpan span, boolean failed) {
        if (span == null) {
            return;
        }
        try {
            if (failed) {
                span.addTag(ObservabilityConstants.TAG_KEY_ERROR, ObservabilityConstants.TAG_TRUE_VALUE);
                span.setStatus(StatusCode.ERROR);
            }
            span.finishSpan();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to finish a Solace span", t);
        }
    }

    static Map<String, String> standardSpanTags(SolaceEventObserver observer) {
        Map<String, String> tags = new HashMap<>();
        tags.put(SolaceEventConstants.TAG_SERVER_ADDRESS, observer.getServerAddress());
        tags.put(SolaceEventConstants.TAG_SERVER_PORT, observer.getServerPort());
        if (!NONE.equals(observer.getDestinationName())) {
            tags.put(SolaceEventConstants.TAG_DESTINATION_NAME, observer.getDestinationName());
            tags.put(SolaceEventConstants.TAG_DESTINATION_KIND, observer.getDestinationKind());
        }
        if (!NONE.equals(observer.getConsumerGroup())) {
            tags.put(SolaceEventConstants.TAG_CONSUMER_GROUP, observer.getConsumerGroup());
        }
        tags.put(SolaceEventConstants.TAG_EVENT_TYPE, SolaceEventConstants.EVENT_TYPE_MESSAGE);
        return tags;
    }

    static Map<String, String> deliveryTags(XMLMessage message) {
        Map<String, String> tags = identityTags(message);
        tags.put(SolaceEventConstants.TAG_EVENT_SIZE, String.valueOf(SolaceEventObserver.payloadSize(message)));
        putIfPresent(tags, SolaceEventConstants.TAG_EVENT_CORRELATION_ID, message.getCorrelationId());
        Long senderTimestamp = message.getSenderTimestamp();
        if (senderTimestamp != null) {
            tags.put(SolaceEventConstants.TAG_EVENT_CREATED, String.valueOf(senderTimestamp));
        }
        try {
            // Solace counts the first delivery; brokers that do not track it throw
            int deliveryCount = message.getDeliveryCount();
            if (deliveryCount > 0) {
                tags.put(SolaceEventConstants.TAG_EVENT_REDELIVERY_COUNT, String.valueOf(deliveryCount - 1));
            }
        } catch (UnsupportedOperationException ignored) {
            // No delivery count on this broker
        }
        return tags;
    }

    // The message id and its position: the replication group message id the broker assigned
    private static Map<String, String> identityTags(XMLMessage message) {
        Map<String, String> tags = new HashMap<>();
        putIfPresent(tags, SolaceEventConstants.TAG_EVENT_ID, message.getApplicationMessageId());
        putIfPresent(tags, SolaceEventConstants.TAG_EVENT_POSITION, positionOf(message));
        return tags;
    }

    private static String positionOf(XMLMessage message) {
        try {
            ReplicationGroupMessageId id = message.getReplicationGroupMessageId();
            return id == null ? null : id.toString();
        } catch (Throwable t) {
            return null;
        }
    }

    /**
     * Returns the W3C trace context a message carries, or an empty map when it has no {@code traceparent}. It is read
     * the way the connector builds the message record: the user properties, overridden by the trace context the
     * broker carries natively.
     */
    static Map<String, String> traceHeadersOf(XMLMessage message) {
        Map<String, String> traceHeaders = new HashMap<>();
        if (message == null) {
            return traceHeaders;
        }
        try {
            BMap<BString, Object> carrier = ValueCreator.createMapValue();
            SDTMap properties = message.getProperties();
            if (properties != null) {
                for (String key : TRACE_HEADERS) {
                    if (properties.containsKey(key)) {
                        Object value = properties.get(key);
                        if (value != null) {
                            carrier.put(StringUtils.fromString(key), StringUtils.fromString(String.valueOf(value)));
                        }
                    }
                }
            }
            SolaceTracingUtil.surfaceNativeTraceContext(message, carrier);
            if (carrier.get(StringUtils.fromString(TRACEPARENT)) == null) {
                return traceHeaders;
            }
            for (String key : TRACE_HEADERS) {
                Object value = carrier.get(StringUtils.fromString(key));
                if (value != null) {
                    traceHeaders.put(key, value.toString());
                }
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to read the trace context of a Solace message", t);
        }
        return traceHeaders;
    }

    static String operationName(String objectName, String action) {
        Module module = ModuleUtils.getModule();
        String prefix = module == null ? "ballerinax/" + SolaceEventConstants.MODULE_SOLACE
                : module.getOrg() + "/" + module.getName();
        return prefix + "/" + objectName + ":" + action;
    }

    private static Map<String, String> linkAttributes(XMLMessage message) {
        return identityTags(message);
    }

    private static void putIfPresent(Map<String, String> tags, String key, String value) {
        if (value != null && !value.isEmpty()) {
            tags.put(key, value);
        }
    }

    /**
     * Returns the trace context of a span source: a trace context map, the observer context of a handler run, or a
     * message record that keeps one of them. Empty when there is no span.
     */
    @SuppressWarnings("unchecked")
    static Map<String, String> spanContextOf(Object source) {
        Object value = source instanceof BMap<?, ?> record ? record.getNativeData(NATIVE_SPAN_CONTEXT) : source;
        if (value instanceof ObserverContext handlerContext) {
            BSpan span = handlerContext.getSpan();
            return span == null ? Map.of() : span.extractContextAsHttpHeaders();
        }
        return value instanceof Map<?, ?> context ? (Map<String, String>) context : Map.of();
    }

    private static Map<String, String> traceContextOfParent(ObserverContext context) {
        BSpan parentSpan = spanOf(context.getParent());
        return parentSpan == null ? Map.of() : parentSpan.extractContextAsHttpHeaders();
    }

    // Null when tracing is off or the call is not observed. A new context is never created: one without a span
    // becomes the parent of the next observed call on the strand, which then fails to start.
    private static BSpan spanOf(ObserverContext context) {
        return context == null || !ObserveUtils.isTracingEnabled() ? null : context.getSpan();
    }
}
