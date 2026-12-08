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

package io.ballerina.lib.solace.config;

import io.ballerina.lib.solace.consumer.AcknowledgementMode;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BDecimal;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;

import java.math.BigDecimal;

/**
 * Topic consumer configuration. Represents the subscription to a topic for receiving messages, shared by both the
 * synchronous (pull-based) MessageConsumer and the asynchronous (push-based) Listener. Maps to
 * TopicConfiguration/TopicServiceConfiguration in Ballerina types.bal.
 *
 * @param topicName                     the name of the topic to subscribe to
 * @param ackMode                       the JCSMP acknowledgement mode (SUPPORTED_MESSAGE_ACK_AUTO or
 *                                      SUPPORTED_MESSAGE_ACK_CLIENT)
 * @param selector                      optional SQL-92 message selector expression for filtering
 * @param durability                    TEMPORARY (ephemeral/direct) or DURABLE (persisted on broker)
 * @param endpointName                  the endpoint name (required if durability is DURABLE)
 * @param transportWindowSize           JCSMP transport window size for flow control (1-255, default 255) - DURABLE
 *                                      only
 * @param ackThreshold                  ACK threshold as percentage of window size (1-75, default 60) - DURABLE only
 * @param ackTimerInMsecs               ACK timer in milliseconds (20-1500); null when unset, so the JCSMP default
 *                                      of 1000 ms applies - DURABLE only
 * @param reconnectTries                number of reconnection attempts after flow goes down (-1 = infinite) - DURABLE
 *                                      only
 * @param reconnectRetryIntervalInMsecs wait time between reconnection attempts in ms (min 50, default 3000) - DURABLE
 *                                      only
 */
public record TopicConsumerConfig(
        String topicName,
        AcknowledgementMode ackMode,
        String selector,
        String durability,
        String endpointName,
        Integer transportWindowSize,
        Integer ackThreshold,
        Integer ackTimerInMsecs,
        Integer reconnectTries,
        int reconnectRetryIntervalInMsecs
) implements ConsumerSubscriptionConfig {

    private static final BString TOPIC_NAME_KEY = StringUtils.fromString("topicName");
    private static final BString ACK_MODE_KEY = StringUtils.fromString("ackMode");
    private static final BString MESSAGE_SELECTOR_KEY = StringUtils.fromString("messageSelector");
    private static final BString DURABILITY_KEY = StringUtils.fromString("durability");
    private static final BString ENDPOINT_NAME_KEY = StringUtils.fromString("endpointName");
    private static final BString TRANSPORT_WINDOW_SIZE_KEY = StringUtils.fromString("transportWindowSize");
    private static final BString ACK_THRESHOLD_KEY = StringUtils.fromString("ackThreshold");
    private static final BString ACK_TIMER_KEY = StringUtils.fromString("ackTimer");
    private static final BString RECONNECT_TRIES_KEY = StringUtils.fromString("reconnectTries");
    private static final BString RECONNECT_RETRY_INTERVAL_KEY = StringUtils.fromString("reconnectRetryInterval");

    private static final String DEFAULT_DURABILITY = "TEMPORARY";

    /**
     * Creates a TopicConsumerConfig from a Ballerina map record.
     *
     * @param config the configuration map
     */
    public TopicConsumerConfig(BMap<BString, Object> config) {
        this(
                extractTopicName(config),
                AcknowledgementMode.valueOf(config.getStringValue(ACK_MODE_KEY).getValue()),
                extractSelector(config),
                extractDurability(config),
                extractEndpointName(config),
                extractOptionalInteger(config, TRANSPORT_WINDOW_SIZE_KEY),
                extractOptionalInteger(config, ACK_THRESHOLD_KEY),
                extractOptionalDecimalMillis(config, ACK_TIMER_KEY),
                extractOptionalInteger(config, RECONNECT_TRIES_KEY),
                decimalToMillis(((BDecimal) config.get(RECONNECT_RETRY_INTERVAL_KEY)).decimalValue())
        );
    }

    private static String extractTopicName(BMap<BString, Object> config) {
        Object value = config.get(TOPIC_NAME_KEY);
        if (value == null) {
            throw new IllegalArgumentException("topicName is required for TopicConsumerConfig");
        }
        return value.toString();
    }

    private static String extractSelector(BMap<BString, Object> config) {
        Object value = config.get(MESSAGE_SELECTOR_KEY);
        return value != null ? value.toString() : null;
    }

    private static String extractDurability(BMap<BString, Object> config) {
        Object value = config.get(DURABILITY_KEY);
        return value != null ? value.toString() : DEFAULT_DURABILITY;
    }

    private static String extractEndpointName(BMap<BString, Object> config) {
        Object value = config.get(ENDPOINT_NAME_KEY);
        return value != null ? value.toString() : null;
    }

    private static Integer extractOptionalInteger(BMap<BString, Object> config, BString key) {
        Object value = config.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.intValue();
        }
        return Integer.parseInt(value.toString());
    }

    /**
     * Check if this is a durable topic subscription.
     *
     * @return true if durability is DURABLE
     */
    public boolean isDurable() {
        return "DURABLE".equalsIgnoreCase(durability);
    }

    /**
     * Validates the shared flow-control bounds, then that endpointName is provided for DURABLE endpoints.
     *
     * @throws IllegalArgumentException if a flow-control bound is violated, or endpointName is missing for
     *                                   DURABLE endpoints
     */
    @Override
    public void validate() {
        ConsumerSubscriptionConfig.super.validate();
        if (!isDurable() && selector != null && !selector.isEmpty()) {
            throw new IllegalArgumentException("messageSelector is not supported for direct topic subscriptions");
        }
        if (isDurable() && (endpointName == null || endpointName.isEmpty())) {
            throw new IllegalArgumentException("endpointName is required when the topic is DURABLE");
        }
    }

    private static int decimalToMillis(BigDecimal seconds) {
        return seconds.multiply(BigDecimal.valueOf(1000)).intValue();
    }

    private static Integer extractOptionalDecimalMillis(BMap<BString, Object> config, BString key) {
        Object value = config.get(key);
        if (value instanceof BDecimal decimal) {
            return decimalToMillis(decimal.decimalValue());
        }
        return null;
    }
}
