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

package io.ballerina.lib.solace.consumer;

import com.solacesystems.jcsmp.BytesMessage;
import com.solacesystems.jcsmp.Destination;
import com.solacesystems.jcsmp.MapMessage;
import com.solacesystems.jcsmp.SDTMap;
import com.solacesystems.jcsmp.TextMessage;
import com.solacesystems.jcsmp.XMLMessage;
import io.ballerina.lib.solace.common.BallerinaSolaceDatabindingException;
import io.ballerina.lib.solace.common.DestinationConverter;
import io.ballerina.lib.solace.common.PropertyConverter;
import io.ballerina.lib.solace.observability.SolaceTracingUtil;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.flags.SymbolFlags;
import io.ballerina.runtime.api.types.ArrayType;
import io.ballerina.runtime.api.types.Field;
import io.ballerina.runtime.api.types.IntersectionType;
import io.ballerina.runtime.api.types.MapType;
import io.ballerina.runtime.api.types.RecordType;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.runtime.api.utils.JsonUtils;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.utils.ValueUtils;
import io.ballerina.runtime.api.utils.XmlUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BTypedesc;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static io.ballerina.lib.solace.common.Constants.NATIVE_MESSAGE;
import static io.ballerina.lib.solace.common.MessageFieldConstants.CORRELATION_ID_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.DELIVERY_COUNT_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.DELIVERY_MODE_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.DESTINATION_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.DMQ_ELIGIBLE_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.EXPIRATION_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.HTTP_CONTENT_ENCODING_PROP;
import static io.ballerina.lib.solace.common.MessageFieldConstants.HTTP_CONTENT_TYPE_PROP;
import static io.ballerina.lib.solace.common.MessageFieldConstants.MESSAGE_ID_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.MESSAGE_TYPE_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PAYLOAD_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PRIORITY_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.PROPERTIES_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.RECEIVE_TIMESTAMP_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.REDELIVERED_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.REPLY_TO_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.SENDER_ID_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.SENDER_TIMESTAMP_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.SEQUENCE_NUMBER_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.SOLACE_ISXML_PROP;
import static io.ballerina.lib.solace.common.MessageFieldConstants.TIME_TO_LIVE_KEY;
import static io.ballerina.lib.solace.common.MessageFieldConstants.USER_DATA_KEY;

/**
 * Converter for translating JCSMP XMLMessage to Ballerina Message record, with payload data binding into a
 * caller-declared target type.
 */
public class MessageConverter {

    /**
     * Converts a JCSMP XMLMessage to a Ballerina Message record, data-binding the payload into the type
     * described by {@code expectedType} (the base {@code Message} type, or a narrowed
     * {@code record {|*Message; T payload;|}}).
     *
     * @param xmlMessage   the JCSMP message to convert
     * @param expectedType the caller-declared expected message type
     * @return the Ballerina Message record
     * @throws Exception if conversion fails
     */
    public static BMap<BString, Object> toBallerinaMessage(XMLMessage xmlMessage, BTypedesc expectedType)
            throws Exception {
        // Create the Message record
        RecordType messageType = resolveRecordType(expectedType);
        BMap<BString, Object> message = ValueCreator.createRecordValue(messageType);
        Map<String, Field> fields = messageType.getFields();

        // Set delivery mode
        putIfDeclared(message, fields, DELIVERY_MODE_KEY,
                StringUtils.fromString(xmlMessage.getDeliveryMode().toString()));

        // Set priority if present (getPriority returns -1 if not set)
        int priority = xmlMessage.getPriority();
        if (priority >= 0) {
            putIfDeclared(message, fields, PRIORITY_KEY, (long) priority);
        }

        // Set time to live (milliseconds converted to decimal seconds)
        long ttl = xmlMessage.getTimeToLive();
        if (ttl > 0) {
            putIfDeclared(message, fields, TIME_TO_LIVE_KEY,
                    ValueCreator.createDecimalValue(BigDecimal.valueOf(ttl, 3)));
        }

        // Set application message ID if present
        String appMsgId = xmlMessage.getApplicationMessageId();
        if (appMsgId != null) {
            putIfDeclared(message, fields, MESSAGE_ID_KEY, StringUtils.fromString(appMsgId));
        }

        // Set application message type if present
        String appMsgType = xmlMessage.getApplicationMessageType();
        if (appMsgType != null) {
            putIfDeclared(message, fields, MESSAGE_TYPE_KEY, StringUtils.fromString(appMsgType));
        }

        // Set correlation ID if present
        String correlationId = xmlMessage.getCorrelationId();
        if (correlationId != null) {
            putIfDeclared(message, fields, CORRELATION_ID_KEY, StringUtils.fromString(correlationId));
        }

        // Set reply-to destination if present
        Destination replyTo = xmlMessage.getReplyTo();
        if (replyTo != null) {
            BMap<BString, Object> replyToMap = DestinationConverter.fromJCSMPDestination(replyTo);
            if (replyToMap != null) {
                putIfDeclared(message, fields, REPLY_TO_KEY, replyToMap);
            }
        }

        // Set sender ID if present
        String senderId = xmlMessage.getSenderId();
        if (senderId != null) {
            putIfDeclared(message, fields, SENDER_ID_KEY, StringUtils.fromString(senderId));
        }

        // Set sender timestamp if present
        Long senderTimestamp = xmlMessage.getSenderTimestamp();
        if (senderTimestamp != null) {
            putIfDeclared(message, fields, SENDER_TIMESTAMP_KEY, senderTimestamp);
        }

        // Set receive timestamp if present (0 means not set)
        long receiveTimestamp = xmlMessage.getReceiveTimestamp();
        if (receiveTimestamp > 0) {
            putIfDeclared(message, fields, RECEIVE_TIMESTAMP_KEY, receiveTimestamp);
        }

        // Set sequence number if present
        Long sequenceNumber = xmlMessage.getSequenceNumber();
        if (sequenceNumber != null) {
            putIfDeclared(message, fields, SEQUENCE_NUMBER_KEY, sequenceNumber);
        }

        // Set redelivered flag
        putIfDeclared(message, fields, REDELIVERED_KEY, xmlMessage.getRedelivered());
        putIfDeclared(message, fields, DMQ_ELIGIBLE_KEY, xmlMessage.isDMQEligible());

        try {
            int deliveryCount = xmlMessage.getDeliveryCount();
            if (deliveryCount > 0) {
                putIfDeclared(message, fields, DELIVERY_COUNT_KEY, (long) deliveryCount);
            }
        } catch (UnsupportedOperationException ignored) {
        }

        // Set expiration if present (set by broker only when calculateMessageExpiration is enabled; 0 means not set)
        long expiration = xmlMessage.getExpiration();
        if (expiration > 0) {
            putIfDeclared(message, fields, EXPIRATION_KEY, expiration);
        }

        // Set destination this message was published to, if present
        Destination destination = xmlMessage.getDestination();
        if (destination != null) {
            BMap<BString, Object> destinationMap = DestinationConverter.fromJCSMPDestination(destination);
            if (destinationMap != null) {
                putIfDeclared(message, fields, DESTINATION_KEY, destinationMap);
            }
        }

        // Set properties, including any trace-context the broker attached natively.
        if (isDeclared(fields, PROPERTIES_KEY)) {
            SDTMap sdtProperties = xmlMessage.getProperties();
            MapType propertiesType = (MapType) TypeUtils.getReferredType(
                    fields.get(PROPERTIES_KEY.getValue()).getFieldType());
            BMap<BString, Object> properties = sdtProperties != null
                    ? PropertyConverter.sdtMapToBallerina(sdtProperties, propertiesType)
                    : ValueCreator.createMapValue(propertiesType);
            SolaceTracingUtil.surfaceNativeTraceContext(xmlMessage, properties);
            surfaceHttpContentHeaders(xmlMessage, properties);
            // No properties on the wire means an empty map, so a type that requires `properties` still binds.
            if (!properties.isEmpty() || !SymbolFlags.isFlagOn(
                    fields.get(PROPERTIES_KEY.getValue()).getFlags(), SymbolFlags.OPTIONAL)) {
                message.put(PROPERTIES_KEY, properties);
            }
        }

        // Set user data if present
        if (xmlMessage.hasUserData()) {
            byte[] userData = xmlMessage.getUserData();
            if (userData != null && userData.length > 0) {
                putIfDeclared(message, fields, USER_DATA_KEY, ValueCreator.createArrayValue(userData));
            }
        }

        // Data-bind and set the payload
        Type payloadType = TypeUtils.getReferredType(fields.get(PAYLOAD_KEY.getValue()).getFieldType());
        Object payload = getPayloadWithIntendedType(xmlMessage, payloadType);
        message.put(PAYLOAD_KEY, payload);
        requireFields(message, fields);

        // Store native message for acknowledgement operations
        message.addNativeData(NATIVE_MESSAGE, xmlMessage);

        return message;
    }

    // A closed subtype of `Message` may leave out any of its optional fields, and its value cannot hold them.
    private static void putIfDeclared(BMap<BString, Object> message, Map<String, Field> fields, BString key,
                                      Object value) {
        if (isDeclared(fields, key)) {
            message.put(key, value);
        }
    }

    // A subtype may make an optional `Message` field required, which the received message need not carry.
    private static void requireFields(BMap<BString, Object> message, Map<String, Field> fields) {
        for (Field field : fields.values()) {
            if (SymbolFlags.isFlagOn(field.getFlags(), SymbolFlags.REQUIRED)
                    && !message.containsKey(StringUtils.fromString(field.getFieldName()))) {
                throw new BallerinaSolaceDatabindingException(String.format("Data binding failed: The message has " +
                        "no '%s', which the requested message type requires", field.getFieldName()));
            }
        }
    }

    // A subtype that includes `*Message` excludes an optional field by redeclaring it as `never`.
    private static boolean isDeclared(Map<String, Field> fields, BString key) {
        Field field = fields.get(key.getValue());
        return field != null && TypeUtils.getReferredType(field.getFieldType()).getTag() != TypeTags.NEVER_TAG;
    }

    /**
     * Extracts the native XMLMessage from a Ballerina Message record.
     *
     * @param message the Ballerina Message record
     * @return the native XMLMessage, or null if not found
     */
    /**
     * Surfaces the SMF HTTP Content Type and Content Encoding fields as message properties.
     *
     * @param xmlMessage the received message
     * @param properties the properties map being built for the Ballerina message
     */
    private static void surfaceHttpContentHeaders(XMLMessage xmlMessage, BMap<BString, Object> properties) {
        if (xmlMessage == null || properties == null) {
            return;
        }
        putIfAbsent(properties, HTTP_CONTENT_TYPE_PROP, xmlMessage.getHTTPContentType());
        putIfAbsent(properties, HTTP_CONTENT_ENCODING_PROP, xmlMessage.getHTTPContentEncoding());
    }

    private static void putIfAbsent(BMap<BString, Object> properties, String key, String value) {
        if (value == null || value.isEmpty()) {
            return;
        }
        BString propertyKey = StringUtils.fromString(key);
        if (properties.containsKey(propertyKey)) {
            return;
        }
        properties.put(propertyKey, StringUtils.fromString(value));
    }

    public static XMLMessage extractNativeMessage(BMap<BString, Object> message) {
        Object nativeMsg = message.getNativeData(NATIVE_MESSAGE);
        if (nativeMsg instanceof XMLMessage) {
            return (XMLMessage) nativeMsg;
        }
        return null;
    }

    private static Object getPayloadWithIntendedType(XMLMessage xmlMessage, Type payloadType) throws Exception {
        int typeTag = payloadType.getTag();
        try {
            if (xmlMessage instanceof TextMessage textMessage) {
                return getPayloadFromTextMessage(textMessage, payloadType, typeTag);
            }
            if (xmlMessage instanceof MapMessage mapMessage) {
                return getPayloadFromMapMessage(mapMessage, payloadType, typeTag);
            }
            if (xmlMessage instanceof BytesMessage bytesMessage) {
                byte[] data = bytesMessage.getData();
                return getPayloadFromBytesMessage(data != null ? data : new byte[0], payloadType, typeTag);
            }
            // Other JCSMP message subtypes (e.g. a raw content message) carry no better native structure
            // than a byte attachment - treat identically to BytesMessage.
            ByteBuffer buf = xmlMessage.getAttachmentByteBuffer();
            byte[] content;
            if (buf != null) {
                content = new byte[buf.remaining()];
                buf.get(content);
            } else {
                content = new byte[0];
            }
            return getPayloadFromBytesMessage(content, payloadType, typeTag);
        } catch (BError bError) {
            throw new BallerinaSolaceDatabindingException("Data binding failed: " + bError.getDetails());
        }
    }

    private static Object getPayloadFromTextMessage(TextMessage message, Type payloadType, int typeTag)
            throws Exception {
        String text = message.getText();
        String textValue = text != null ? text : "";
        if (typeTag == TypeTags.ANYDATA_TAG) {
            if (isXmlMarked(message)) {
                return XmlUtils.parse(textValue);
            }
            return StringUtils.fromString(text);
        }
        if (typeTag == TypeTags.STRING_TAG) {
            return StringUtils.fromString(text);
        }
        if (typeTag == TypeTags.XML_TAG) {
            if (!isXmlMarked(message)) {
                throw new BallerinaSolaceDatabindingException(
                        "Data binding failed: Cannot bind TextMessage to 'xml' type. Message is missing XML " +
                                "marker property");
            }
            return XmlUtils.parse(textValue);
        }
        throw new BallerinaSolaceDatabindingException(
                String.format("Data binding failed: Cannot bind TextMessage to type '%s'. " +
                        "Expected 'string' or 'xml'", payloadType));
    }

    private static boolean isXmlMarked(XMLMessage message) throws Exception {
        SDTMap properties = message.getProperties();
        if (properties == null) {
            return false;
        }
        Object marker = properties.get(SOLACE_ISXML_PROP);
        return marker instanceof Boolean bool && bool;
    }

    private static Object getPayloadFromMapMessage(MapMessage message, Type payloadType, int typeTag)
            throws Exception {
        SDTMap sdtMap = message.getMap();
        if (typeTag == TypeTags.MAP_TAG) {
            MapType targetMapType = (MapType) payloadType;
            return sdtMap != null ? PropertyConverter.sdtMapToBallerina(sdtMap, targetMapType)
                    : ValueCreator.createMapValue(targetMapType);
        }
        if (typeTag == TypeTags.ANYDATA_TAG) {
            return sdtMap != null ? PropertyConverter.sdtMapToBallerina(sdtMap, null) : ValueCreator.createMapValue();
        }
        if (typeTag == TypeTags.RECORD_TYPE_TAG) {
            BMap<BString, Object> map = sdtMap != null ? PropertyConverter.sdtMapToBallerina(sdtMap, null)
                    : ValueCreator.createMapValue();
            return ValueUtils.convert(map, payloadType);
        }
        throw new BallerinaSolaceDatabindingException(
                String.format("Data binding failed: Cannot bind MapMessage to type '%s'. " +
                        "Expected 'map<solace:Value>'", payloadType));
    }

    private static Object getPayloadFromBytesMessage(byte[] bytes, Type payloadType, int typeTag) {
        if (typeTag == TypeTags.STRING_TAG || typeTag == TypeTags.XML_TAG) {
            throw new BallerinaSolaceDatabindingException(
                    String.format("Data binding failed: Cannot bind BytesMessage to type '%s'. " +
                            "Use TextMessage for string/xml payloads", payloadType));
        }
        if (typeTag == TypeTags.MAP_TAG) {
            throw new BallerinaSolaceDatabindingException(
                    String.format("Data binding failed: Cannot bind BytesMessage to type '%s'. " +
                            "Use MapMessage for map payloads", payloadType));
        }
        if (typeTag == TypeTags.ANYDATA_TAG) {
            return ValueCreator.createArrayValue(bytes);
        }
        if (typeTag == TypeTags.ARRAY_TAG) {
            Type elementType = TypeUtils.getReferredType(((ArrayType) payloadType).getElementType());
            if (elementType.getTag() == TypeTags.BYTE_TAG) {
                return ValueCreator.createArrayValue(bytes);
            }
        }
        String jsonString = new String(bytes, StandardCharsets.UTF_8);
        return ValueUtils.convert(JsonUtils.parse(jsonString), payloadType);
    }

    /**
     * Resolves the {@code Message} (or narrowed subtype) {@link RecordType} described by a {@link BTypedesc},
     * unwrapping named type references and {@code readonly} intersection types.
     */
    private static RecordType resolveRecordType(BTypedesc bTypedesc) {
        Type referredType = TypeUtils.getReferredType(bTypedesc.getDescribingType());
        if (referredType.getTag() == TypeTags.INTERSECTION_TAG) {
            Type constituent = ((IntersectionType) referredType).getConstituentTypes().get(0);
            return (RecordType) TypeUtils.getReferredType(constituent);
        }
        return (RecordType) referredType;
    }
}
