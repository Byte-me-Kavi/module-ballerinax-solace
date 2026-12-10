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

package io.ballerina.lib.solace.observability;

import com.solace.messaging.trace.propagation.MessageTracingSupport;
import com.solace.messaging.trace.propagation.TraceContext;
import com.solace.messaging.trace.propagation.TraceContextSetter;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.SDTException;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.TracersStore;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;

import static io.ballerina.lib.solace.common.Constants.NATIVE_MESSAGE;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PROPERTIES_KEY;
import static io.ballerina.lib.solace.observability.SolaceMetricsUtil.getDestination;
import static io.ballerina.lib.solace.observability.SolaceMetricsUtil.getUrl;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.TAG_KEY_DESTINATION;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.TAG_KEY_URL;

/**
 * Tracing utility for the Solace connector.
 */
public class SolaceTracingUtil {

    // W3C trace-context field names, matching what the OpenTelemetry propagator declares.
    private static final String TRACEPARENT = "traceparent";
    private static final String TRACESTATE = "tracestate";
    private static final String BAGGAGE = "baggage";
    private static final String W3C_VERSION = "00";
    private static final String SAMPLED_FLAGS = "01";
    private static final String NOT_SAMPLED_FLAGS = "00";
    private static final String TRACEPARENT_DELIMITER = "-";
    private static final int TRACE_ID_LENGTH = 16;
    private static final int SPAN_ID_LENGTH = 8;
    private static final HexFormat HEX_FORMAT = HexFormat.of();

    public static void traceResourceInvocation(Environment env, BObject object, String destination) {
        if (!ObserveUtils.isTracingEnabled()) {
            return;
        }
        ObserverContext ctx = ObserveUtils.getObserverContextOfCurrentFrame(env);
        // An unobserved call has nothing to tag. A context created here would have no span, and left on the strand
        // it would become the parent of the next observed call, which then fails to start its span.
        if (ctx == null) {
            return;
        }
        ctx.addTag(TAG_KEY_URL, getUrl(object));
        ctx.addTag(TAG_KEY_DESTINATION, destination);
    }

    public static void traceResourceInvocation(Environment env, BObject object) {
        if (!ObserveUtils.isTracingEnabled()) {
            return;
        }
        ObserverContext ctx = ObserveUtils.getObserverContextOfCurrentFrame(env);
        // See above: never create a context without a span
        if (ctx == null) {
            return;
        }
        ctx.addTag(TAG_KEY_URL, getUrl(object));
        ctx.addTag(TAG_KEY_DESTINATION, getDestination(object));
    }

    /**
     * Returns the current span's context serialized by the configured OpenTelemetry propagator.
     *
     * @param env the Ballerina environment of the publishing native call
     * @return the carrier map, or null if tracing is disabled or there is no active span to propagate
     */
    public static Map<String, String> getTraceContextHeaders(Environment env) {
        if (!ObserveUtils.isTracingEnabled()) {
            return null;
        }
        ObserverContext ctx = ObserveUtils.getObserverContextOfCurrentFrame(env);
        if (ctx == null) {
            return null;
        }
        return ObserveUtils.getContextProperties(ctx);
    }

    /**
     * Reads the trace-context entries (if any) out of a received Ballerina message's {@code properties} field, or
     * out of the native message when the message type does not declare {@code properties}.
     *
     * @param message the Ballerina message record
     * @return a (possibly empty) carrier map of the trace-context entries found
     */
    @SuppressWarnings("unchecked")
    public static Map<String, String> extractTraceContextHeaders(BMap<BString, Object> message) {
        Map<String, String> carrier = new HashMap<>();
        if (message == null) {
            return carrier;
        }
        Object propsObj = message.get(PROPERTIES_KEY);
        BMap<BString, Object> props;
        if (propsObj instanceof BMap) {
            props = (BMap<BString, Object>) propsObj;
        } else if (message.getNativeData(NATIVE_MESSAGE) instanceof XMLMessage xmlMessage) {
            props = nativeTraceProperties(xmlMessage);
        } else {
            return carrier;
        }
        for (String field : propagationFields()) {
            putIfPresent(carrier, props, field);
        }
        return carrier;
    }

    /**
     * Collects the trace-context entries of a received message the same way the consumer surfaces them as properties.
     */
    private static BMap<BString, Object> nativeTraceProperties(XMLMessage xmlMessage) {
        BMap<BString, Object> props = ValueCreator.createMapValue();
        SDTMap sdtProperties = xmlMessage.getProperties();
        if (sdtProperties != null) {
            for (String field : propagationFields()) {
                try {
                    Object value = sdtProperties.get(field);
                    if (value != null) {
                        props.put(StringUtils.fromString(field), StringUtils.fromString(value.toString()));
                    }
                } catch (SDTException ignored) {
                }
            }
        }
        surfaceNativeTraceContext(xmlMessage, props);
        return props;
    }

    /**
     * Writes the publishing span's trace-context onto an outbound message.
     *
     * @param env        the Ballerina environment of the publishing native call
     * @param xmlMessage the outbound JCSMP message
     * @throws Exception if the message's property map cannot be written
     */
    public static void applyTraceContext(Environment env, XMLMessage xmlMessage) throws Exception {
        Map<String, String> carrier = getTraceContextHeaders(env);
        if (carrier == null || carrier.isEmpty() || xmlMessage == null) {
            return;
        }
        String traceParent = carrier.get(TRACEPARENT);
        String traceState = carrier.get(TRACESTATE);

        setNativeTraceContext(xmlMessage, traceParent, traceState);

        SDTMap properties = xmlMessage.getProperties();
        if (properties == null) {
            properties = JCSMPFactory.onlyInstance().createMap();
        }
        if (traceParent != null && !properties.containsKey(TRACEPARENT)) {
            properties.putString(TRACEPARENT, traceParent);
        }
        if (traceState != null && !traceState.isEmpty() && !properties.containsKey(TRACESTATE)) {
            properties.putString(TRACESTATE, traceState);
        }
        // W3C baggage has no native field on the message, so it travels in the user properties only
        String baggage = carrier.get(BAGGAGE);
        if (baggage != null && !baggage.isEmpty() && !properties.containsKey(BAGGAGE)) {
            properties.putString(BAGGAGE, baggage);
        }
        xmlMessage.setProperties(properties);
    }

    /**
     * Sets the message's native trace-context from a W3C {@code traceparent}, the form the propagator produces.
     */
    private static void setNativeTraceContext(XMLMessage xmlMessage, String traceParent, String traceState) {
        if (traceParent == null || !(xmlMessage instanceof MessageTracingSupport tracing)) {
            return;
        }
        // <version>-<32 hex trace id>-<16 hex span id>-<2 hex flags>
        String[] parts = traceParent.split(TRACEPARENT_DELIMITER);
        if (parts.length < 4 || parts[1].length() != TRACE_ID_LENGTH * 2
                || parts[2].length() != SPAN_ID_LENGTH * 2 || parts[3].length() < 2) {
            return;
        }
        byte[] traceId;
        byte[] spanId;
        byte[] flags;
        try {
            traceId = HEX_FORMAT.parseHex(parts[1]);
            spanId = HEX_FORMAT.parseHex(parts[2]);
            flags = HEX_FORMAT.parseHex(parts[3].substring(0, 2));
        } catch (IllegalArgumentException e) {
            // Not valid hex, so there is no usable context to hand to the broker.
            return;
        }
        TraceContextSetter setter = tracing.contextSetter();
        setter.setTraceIdBytes16(traceId);
        setter.setSpanIdBytes8(spanId);
        setter.setSampled((flags[0] & 0x01) != 0);
        if (traceState != null && !traceState.isEmpty()) {
            setter.setTraceState(traceState);
        }
    }

    /**
     * Copies the trace-context the broker attached to a message into its user properties.
     *
     * @param xmlMessage the received JCSMP message
     * @param properties the Ballerina property map being built for it, mutated in place
     */
    public static void surfaceNativeTraceContext(XMLMessage xmlMessage, BMap<BString, Object> properties) {
        if (xmlMessage == null || properties == null) {
            return;
        }
        Collection<String> fields = propagationFields();
        if (fields.isEmpty() || !fields.contains(TRACEPARENT)) {
            return;
        }
        if (!(xmlMessage instanceof MessageTracingSupport tracing)) {
            return;
        }
        TraceContext context = firstUsable(tracing.transportContext(), tracing.creationContext());
        if (context == null) {
            return;
        }
        properties.put(StringUtils.fromString(TRACEPARENT), StringUtils.fromString(toTraceParent(context)));
        String traceState = context.getTraceState();
        if (traceState != null && !traceState.isEmpty() && fields.contains(TRACESTATE)) {
            properties.put(StringUtils.fromString(TRACESTATE), StringUtils.fromString(traceState));
        }
    }

    /**
     * Returns the first context carrying a usable trace and span id, or null when neither is set.
     */
    private static TraceContext firstUsable(TraceContext... contexts) {
        for (TraceContext context : contexts) {
            if (context != null && isSet(context.getTraceIdBytes16(), TRACE_ID_LENGTH)
                    && isSet(context.getSpanIdBytes8(), SPAN_ID_LENGTH)) {
                return context;
            }
        }
        return null;
    }

    /**
     * An id is set when it has the expected length and is not all zero bytes.
     */
    private static boolean isSet(byte[] id, int expectedLength) {
        if (id == null || id.length != expectedLength) {
            return false;
        }
        for (byte octet : id) {
            if (octet != 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Renders a native trace-context as a W3C {@code traceparent} header value.
     */
    private static String toTraceParent(TraceContext context) {
        return String.join(TRACEPARENT_DELIMITER,
                W3C_VERSION,
                HEX_FORMAT.formatHex(context.getTraceIdBytes16()),
                HEX_FORMAT.formatHex(context.getSpanIdBytes8()),
                context.isSampled() ? SAMPLED_FLAGS : NOT_SAMPLED_FLAGS);
    }

    private static Collection<String> propagationFields() {
        TracersStore store = TracersStore.getInstance();
        if (!store.isInitialized()) {
            return Collections.emptyList();
        }
        return store.getPropagators().getTextMapPropagator().fields();
    }

    private static void putIfPresent(Map<String, String> carrier, BMap<BString, Object> props, String key) {
        Object value = props.get(StringUtils.fromString(key));
        if (value != null) {
            carrier.put(key, value.toString());
        }
    }

    private SolaceTracingUtil() {
    }
}
