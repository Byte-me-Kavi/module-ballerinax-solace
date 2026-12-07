/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.org).
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.solace.observability;

import com.solace.messaging.trace.propagation.MessageTracingSupport;
import com.solace.messaging.trace.propagation.TraceContextSetter;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.TextMessage;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.tracer.TracersStore;
import io.ballerina.runtime.observability.tracer.spi.TracerProvider;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.util.HexFormat;
import java.util.Map;

import static io.ballerina.lib.solace.common.Constants.NATIVE_MESSAGE;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PROPERTIES_KEY;
import static org.testng.Assert.assertEquals;

public class SolaceTracingUtilTest {

    private static final String NATIVE_TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
    private static final String RECORD_TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final String BROKER_TRACEPARENT = "00-5c4a6b8d2e1f4a3b9c8d7e6f5a4b3c2d-1a2b3c4d5e6f7a8b-01";

    @BeforeClass
    public void enableW3cPropagation() {
        TracersStore.getInstance().setTracerGenerator(new TracerProvider() {
            @Override
            public String getName() {
                return "test";
            }

            @Override
            public void init() {
            }

            @Override
            public Tracer getTracer(String serviceName) {
                return OpenTelemetry.noop().getTracer(serviceName);
            }

            @Override
            public ContextPropagators getPropagators() {
                return ContextPropagators.create(W3CTraceContextPropagator.getInstance());
            }
        });
    }

    @AfterClass
    public void disablePropagation() {
        TracersStore.getInstance().setTracerGenerator(null);
    }

    @Test
    public void testReadsTraceContextFromProperties() throws Exception {
        BMap<BString, Object> message = receivedMessage();
        BMap<BString, Object> properties = ValueCreator.createMapValue();
        properties.put(StringUtils.fromString("traceparent"), StringUtils.fromString(RECORD_TRACEPARENT));
        message.put(PROPERTIES_KEY, properties);

        assertEquals(SolaceTracingUtil.extractTraceContextHeaders(message), Map.of("traceparent", RECORD_TRACEPARENT));
    }

    @Test
    public void testReadsTraceContextFromNativeMessageWhenTypeHasNoProperties() throws Exception {
        assertEquals(SolaceTracingUtil.extractTraceContextHeaders(receivedMessage()),
                Map.of("traceparent", NATIVE_TRACEPARENT));
    }

    @Test
    public void testReadsBrokerTraceContextWhenTypeHasNoProperties() throws Exception {
        TextMessage nativeMessage = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
        setBrokerTraceContext(nativeMessage);

        assertEquals(SolaceTracingUtil.extractTraceContextHeaders(withNativeMessage(nativeMessage)),
                Map.of("traceparent", BROKER_TRACEPARENT));
    }

    @Test
    public void testBrokerTraceContextTakesPrecedenceOverNativeProperties() throws Exception {
        BMap<BString, Object> message = receivedMessage();
        setBrokerTraceContext((TextMessage) message.getNativeData(NATIVE_MESSAGE));

        assertEquals(SolaceTracingUtil.extractTraceContextHeaders(message), Map.of("traceparent", BROKER_TRACEPARENT));
    }

    private static BMap<BString, Object> receivedMessage() throws Exception {
        TextMessage nativeMessage = JCSMPFactory.onlyInstance().createMessage(TextMessage.class);
        SDTMap nativeProperties = JCSMPFactory.onlyInstance().createMap();
        nativeProperties.putString("traceparent", NATIVE_TRACEPARENT);
        nativeMessage.setProperties(nativeProperties);
        return withNativeMessage(nativeMessage);
    }

    private static BMap<BString, Object> withNativeMessage(TextMessage nativeMessage) {
        BMap<BString, Object> message = ValueCreator.createMapValue();
        message.addNativeData(NATIVE_MESSAGE, nativeMessage);
        return message;
    }

    private static void setBrokerTraceContext(TextMessage nativeMessage) {
        String[] parts = BROKER_TRACEPARENT.split("-");
        TraceContextSetter setter = ((MessageTracingSupport) nativeMessage).contextSetter();
        setter.setTraceIdBytes16(HexFormat.of().parseHex(parts[1]));
        setter.setSpanIdBytes8(HexFormat.of().parseHex(parts[2]));
        setter.setSampled(true);
    }
}
