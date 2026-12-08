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

import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.tracer.BSpan;

import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Observer context of one listener handler run. The runtime starts the handler span from it as a child of the span
 * that published the message. It keeps the tags the connector has always put on handler spans and adds the standard
 * per-message tags once the span exists.
 */
class SolaceDeliveryObserverContext extends SolaceObserverContext {

    private static final Logger LOGGER = Logger.getLogger(SolaceDeliveryObserverContext.class.getName());

    private final Map<String, String> spanTags;

    SolaceDeliveryObserverContext(String url, String vpn, String destination, String destinationKind,
                                  Map<String, String> traceContext, Map<String, String> spanTags) {
        super(SolaceObservabilityConstants.CONTEXT_CONSUMER, url, destination);
        withVpn(vpn);
        withDestinationKind(destinationKind);
        if (traceContext != null && !traceContext.isEmpty()) {
            addProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES, traceContext);
        }
        this.spanTags = spanTags;
    }

    @Override
    public void setSpan(BSpan span) {
        super.setSpan(span);
        if (span == null) {
            return;
        }
        try {
            span.addTags(spanTags);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag a Solace handler span", t);
        }
    }
}
