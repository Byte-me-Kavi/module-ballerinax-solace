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

package io.ballerina.lib.solace.common;

import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BString;

/**
 * Constants for Ballerina Message record field keys. Shared between consumer and producer MessageConverter classes.
 */
public class MessageFieldConstants {

    // Message field keys
    public static final BString PAYLOAD_KEY = StringUtils.fromString("payload");
    public static final BString DELIVERY_MODE_KEY = StringUtils.fromString("deliveryMode");
    public static final BString PRIORITY_KEY = StringUtils.fromString("priority");
    public static final BString TIME_TO_LIVE_KEY = StringUtils.fromString("timeToLive");
    public static final BString MESSAGE_ID_KEY = StringUtils.fromString("messageId");
    public static final BString MESSAGE_TYPE_KEY = StringUtils.fromString("messageType");
    public static final BString CORRELATION_ID_KEY = StringUtils.fromString("correlationId");
    public static final BString REPLY_TO_KEY = StringUtils.fromString("replyTo");
    public static final BString SENDER_ID_KEY = StringUtils.fromString("senderId");
    public static final BString SENDER_TIMESTAMP_KEY = StringUtils.fromString("senderTimestamp");
    public static final BString RECEIVE_TIMESTAMP_KEY = StringUtils.fromString("receiveTimestamp");
    public static final BString SEQUENCE_NUMBER_KEY = StringUtils.fromString("sequenceNumber");
    public static final BString REDELIVERED_KEY = StringUtils.fromString("redelivered");
    public static final BString DELIVERY_COUNT_KEY = StringUtils.fromString("deliveryCount");
    public static final BString EXPIRATION_KEY = StringUtils.fromString("expiration");
    public static final BString PROPERTIES_KEY = StringUtils.fromString("properties");
    public static final BString USER_DATA_KEY = StringUtils.fromString("userData");
    public static final BString DMQ_ELIGIBLE_KEY = StringUtils.fromString("dmqEligible");

    public static final BString DESTINATION_KEY = StringUtils.fromString("destination");

    // Destination field keys
    public static final BString TOPIC_NAME_KEY = StringUtils.fromString("topicName");
    public static final BString QUEUE_NAME_KEY = StringUtils.fromString("queueName");

    // Synthetic message-property key marking a TextMessage's text payload as XML. Must match the
    // Ballerina-level `solace:SOLACE_ISXML_PROP` constant declared in `ballerina/types.bal`.
    public static final String SOLACE_ISXML_PROP = "solace_isXML";

    // Synthetic message-property keys surfacing the SMF HTTP Content Type and Content Encoding
    // fields.
    public static final String HTTP_CONTENT_TYPE_PROP = "solace_httpContentType";
    public static final String HTTP_CONTENT_ENCODING_PROP = "solace_httpContentEncoding";

}
