// Copyright (c) 2026 WSO2 LLC. (http://www.wso2.org).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/test;

@test:Config {groups: ["producer", "consumer", "dmq"]}
function testDmqEligibleFlagReachesConsumer() returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    check producer->send({payload: "eligible", deliveryMode: PERSISTENT, messageId: "eligible", dmqEligible: true},
            {queueName: DMQ_FLAG_QUEUE});
    check producer->send({payload: "default", deliveryMode: PERSISTENT, messageId: "default"},
            {queueName: DMQ_FLAG_QUEUE});
    check producer->close();

    map<boolean?> received = check receiveDmqEligibleFlags(DMQ_FLAG_QUEUE, 2);
    test:assertEquals(received, {"eligible": true, "default": false});
}

@test:Config {groups: ["producer", "consumer", "dmq"]}
function testRejectedDmqEligibleMessageMovesToDeadMessageQueue() returns error? {
    MessageProducer producer = check new (BROKER_URL, {...connectionConfig()});
    // The DMQ-eligible message is rejected last, so once it reaches the dead message queue the other was settled too.
    check producer->send({payload: "default", deliveryMode: PERSISTENT, messageId: "default"},
            {queueName: DMQ_REJECT_QUEUE});
    check producer->send({payload: "eligible", deliveryMode: PERSISTENT, messageId: "eligible", dmqEligible: true},
            {queueName: DMQ_REJECT_QUEUE});
    check producer->close();

    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName: DMQ_REJECT_QUEUE, ackMode: CLIENT_ACK}
    });
    error? rejected = rejectMessages(consumer, 2);
    check consumer->close();
    check rejected;

    // The VPN honours the publisher's flag (see init-solace.sh), so the broker discards the message sent without it.
    // The broker clears the flag when it moves a message to a dead message queue.
    map<boolean?> deadLettered = check receiveDmqEligibleFlags(DMQ_REJECT_DEAD_MESSAGE_QUEUE, 1);
    test:assertEquals(deadLettered, {"eligible": false});
    test:assertTrue(check queueIsEmpty(DMQ_REJECT_DEAD_MESSAGE_QUEUE),
            "Only the DMQ-eligible message should be dead-lettered");
}

isolated function rejectMessages(MessageConsumer consumer, int count) returns error? {
    foreach int _ in 0 ..< count {
        Message? message = check consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
        if message is () {
            return error("Expected a message to reject");
        }
        check consumer->nack(message, requeue = false);
    }
}

// Receives `count` messages and maps each message ID to the received `dmqEligible` flag.
isolated function receiveDmqEligibleFlags(string queueName, int count) returns map<boolean?>|error {
    MessageConsumer consumer = check new (BROKER_URL, {
        messageVpn: MESSAGE_VPN,
        auth: {username: BROKER_USERNAME, password: BROKER_PASSWORD},
        subscriptionConfig: {queueName}
    });
    map<boolean?> flags = {};
    error? result = ();
    foreach int _ in 0 ..< count {
        Message|Error? message = consumer->receive(DEFAULT_RECEIVE_TIMEOUT);
        if message is Error {
            result = message;
            break;
        }
        if message is () {
            result = error(string `Expected ${count} messages on ${queueName}, received ${flags.length()}`);
            break;
        }
        flags[message.messageId ?: ""] = message.dmqEligible;
    }
    check consumer->close();
    check result;
    return flags;
}
