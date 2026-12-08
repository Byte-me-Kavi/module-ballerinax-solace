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

import com.solacesystems.jcsmp.SessionEvent;
import com.solacesystems.jcsmp.SessionEventArgs;
import com.solacesystems.jcsmp.SessionEventHandler;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Session event handler that moves the {@code event_links_active} link of a session. JCSMP takes one handler per
 * session, so this one wraps the connector's own handler, which keeps recording the {@code solace_*} metrics.
 */
public final class SolaceLinkEventHandler implements SessionEventHandler {

    private static final Logger LOGGER = Logger.getLogger(SolaceLinkEventHandler.class.getName());

    private final SessionEventHandler delegate;
    private final SolaceEventObserver observer;

    public SolaceLinkEventHandler(SessionEventHandler delegate, SolaceEventObserver observer) {
        this.delegate = delegate;
        this.observer = observer;
    }

    @Override
    public void handleEvent(SessionEventArgs event) {
        try {
            if (delegate != null) {
                delegate.handleEvent(event);
            }
        } finally {
            try {
                SessionEvent sessionEvent = event.getEvent();
                if (sessionEvent == SessionEvent.RECONNECTING || sessionEvent == SessionEvent.DOWN_ERROR) {
                    observer.linkState(false);
                } else if (sessionEvent == SessionEvent.RECONNECTED) {
                    observer.linkState(true);
                }
            } catch (Throwable t) {
                // Never let a metrics failure reach the JCSMP reactor thread
                LOGGER.log(Level.FINE, "Failed to record a Solace session event", t);
            }
        }
    }
}
