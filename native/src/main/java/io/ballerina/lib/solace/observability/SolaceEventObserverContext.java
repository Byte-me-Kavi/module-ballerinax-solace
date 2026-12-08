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

import io.ballerina.runtime.observability.ObserverContext;

import static io.ballerina.lib.solace.observability.SolaceEventConstants.NONE;

/**
 * Observer context that carries the identity tags of every {@code event_*} metric.
 */
class SolaceEventObserverContext extends ObserverContext {

    SolaceEventObserverContext(String type, String serverAddress, String serverPort) {
        addTag(SolaceEventConstants.TAG_MODULE, SolaceEventConstants.MODULE_SOLACE);
        addTag(SolaceEventConstants.TAG_PROTOCOL, SolaceEventConstants.PROTOCOL_SMF);
        addTag(SolaceEventConstants.TAG_TYPE, type);
        addTag(SolaceEventConstants.TAG_SERVER_ADDRESS, serverAddress != null ? serverAddress : NONE);
        addTag(SolaceEventConstants.TAG_SERVER_PORT, serverPort != null ? serverPort : NONE);
    }

    SolaceEventObserverContext(String type, String serverAddress, String serverPort, String destination,
                               String destinationKind) {
        this(type, serverAddress, serverPort);
        addTag(SolaceEventConstants.TAG_DESTINATION_TEMPLATE,
                destination != null && !destination.isEmpty() ? destination : NONE);
        addTag(SolaceEventConstants.TAG_DESTINATION_KIND, destinationKind != null ? destinationKind : NONE);
    }
}
