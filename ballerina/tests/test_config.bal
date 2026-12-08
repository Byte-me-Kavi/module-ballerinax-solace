// Copyright (c) 2025 WSO2 LLC. (http://www.wso2.org).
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

// Broker connection configuration
const string BROKER_URL = "tcp://localhost:55554";
const string BROKER_URL_COMPRESSED = "tcp://localhost:55003";
const string BROKER_URL_TLS = "tcps://localhost:55443";
const string CLIENT_TRUSTSTORE_PATH = "tests/resources/certs/generated/client-truststore.p12";

// Credentials of the test broker and truststore. Provided through tests/Config.toml, which the build copies from
// tests/resources/config-test.toml.
configurable string CLIENT_TRUSTSTORE_PASSWORD = ?;
configurable string BROKER_USERNAME = ?;
configurable string BROKER_PASSWORD = ?;

// Mock OAuth2/OIDC identity provider (see docker-compose.yaml's mock-idp service).
const string MOCK_IDP_URL = "http://localhost:9090";

// Auth test settings. Provided through tests/Config.toml (copied from tests/resources/config-test.toml), as values
// assigned to auth-related names in the code are reported as hard-coded secrets.
configurable string OAUTH_ISSUER = ?;
configurable string OAUTH_HOST_HEADER = ?;
configurable string CONSUMER_OAUTH_ACCESS_QUEUE = ?;
configurable string CONSUMER_OAUTH_OIDC_QUEUE = ?;
configurable string CONSUMER_BASIC_AUTH_QUEUE = ?;

const string MESSAGE_VPN = "default";
const string BROKER_REST_EP_URL = "localhost:9000";

// Test message content
const string TEXT_MESSAGE_CONTENT = "Hello Solace SMF!";

// Convenience aliases for tests that assert on a concrete payload type - narrows the now-`anydata`
// `Message.payload` field back to a specific type via structural record narrowing. Purely a
// static-type convenience; the wire format/behavior is unaffected.
type BytesPayloadMessage record {|
    *Message;
    byte[] payload;
|};

type StringPayloadMessage record {|
    *Message;
    string payload;
|};

// Producer test queues
const string DMQ_FLAG_QUEUE = "test/dmq/flag/queue";
const string DMQ_REJECT_QUEUE = "test/dmq/reject/queue";
const string DMQ_REJECT_DEAD_MESSAGE_QUEUE = "test/dmq/reject/dmq";
const string PRODUCER_INIT_QUEUE = "test/producer/init/queue";
const string PRODUCER_TEXT_QUEUE = "test/producer/text/queue";
const string PRODUCER_BINARY_QUEUE = "test/producer/binary/queue";
const string PRODUCER_PROPERTIES_QUEUE = "test/producer/properties/queue";
const string PRODUCER_METADATA_QUEUE = "test/producer/metadata/queue";
const string PRODUCER_TTL_QUEUE = "test/producer/ttl/queue";
const string PRODUCER_PERSISTENT_QUEUE = "test/producer/persistent/queue";
const string PRODUCER_USERDATA_QUEUE = "test/producer/userdata/queue";
const string PRODUCER_EMPTY_USERDATA_QUEUE = "test/producer/userdata/empty/queue";
const string PRODUCER_COMPRESSION_QUEUE = "test/producer/compression/queue";
const string PRODUCER_GRACEFUL_CLOSE_QUEUE = "test/producer/graceful-close/queue";
const int GRACEFUL_CLOSE_ROUND_COUNT = 10;
const int GRACEFUL_CLOSE_MESSAGES_PER_ROUND = 5;
const int GRACEFUL_CLOSE_MESSAGE_COUNT = 50;
const int GRACEFUL_CLOSE_PAYLOAD_BYTES = 1048576;
const string PRODUCER_CONFIRMATION_QUEUE = "test/producer/confirmation/queue";
// Ingress is shut down on this queue, and it rejects the guaranteed messages it discards (see init-solace.sh)
const string PRODUCER_CONFIRMATION_SHUTDOWN_QUEUE = "test/producer/confirmation/shutdown/queue";

// Producer transaction test queues
const string PRODUCER_TX_COMMIT_QUEUE = "test/producer/tx/commit/queue";
const string PRODUCER_TX_ROLLBACK_QUEUE = "test/producer/tx/rollback/queue";
const string PRODUCER_TX_MULTIPLE_QUEUE = "test/producer/tx/multiple/queue";
const string PRODUCER_CONCURRENCY_QUEUE = "test/producer/concurrency/queue";
const string PRODUCER_TX_CONCURRENCY_QUEUE = "test/producer/tx/concurrency/queue";

// Producer test topics
const string PRODUCER_TOPIC = "test/producer/topic";

// Consumer test queues
const string CONSUMER_INIT_QUEUE = "test/consumer/init/queue";
const string CONSUMER_TEXT_QUEUE = "test/consumer/text/queue";
const string CONSUMER_BINARY_QUEUE = "test/consumer/binary/queue";
const string CONSUMER_PROPERTIES_QUEUE = "test/consumer/properties/queue";
const string CONSUMER_METADATA_QUEUE = "test/consumer/metadata/queue";
const string CONSUMER_EXPIRATION_QUEUE = "test/consumer/expiration/queue";
const string CONSUMER_TIMEOUT_QUEUE = "test/consumer/timeout/queue";
const string CONSUMER_NOWAIT_QUEUE = "test/consumer/nowait/queue";
const string CONSUMER_CONCURRENCY_QUEUE = "test/consumer/concurrency/queue";
const string CONSUMER_CONCURRENCY_TOPIC = "test/consumer/concurrency/topic";
const string CONSUMER_CANCEL_QUEUE = "test/consumer/cancel/queue";
const string CONSUMER_TX_CONCURRENCY_QUEUE = "test/consumer/tx/concurrency/queue";
const string CONSUMER_SELECTOR_QUEUE = "test/consumer/selector/queue";
const string CONSUMER_MULTIPLE_QUEUE = "test/consumer/multiple/queue";
const string CONSUMER_FLOW_QUEUE = "test/consumer/flow/queue";
const string CONSUMER_STANDBY_QUEUE = "test/consumer/standby/queue";
const string CONSUMER_TX_STANDBY_QUEUE = "test/consumer/tx/standby/queue";
const string CONSUMER_STANDBY_DURABLE_TOPIC = "test/consumer/standby/durable/topic";
const string CONSUMER_STANDBY_DURABLE_ENDPOINT = "test-consumer-standby-durable-endpoint";

// Consumer transaction test queues
const string CONSUMER_TX_COMMIT_QUEUE = "test/consumer/tx/commit/queue";
const string CONSUMER_TX_ROLLBACK_QUEUE = "test/consumer/tx/rollback/queue";
const string CONSUMER_TX_MULTIPLE_QUEUE = "test/consumer/tx/multiple/queue";
const string CONSUMER_TX_MIXED_QUEUE = "test/consumer/tx/mixed/queue";
const string CONSUMER_TX_COORDINATED_QUEUE = "test/consumer/tx/coordinated/queue";

// Consumer test topics
const string CONSUMER_DIRECT_TOPIC = "test/consumer/direct/topic";
const string CONSUMER_EMPTY_DIRECT_TOPIC = "test/consumer/direct/empty/topic";
const string CONSUMER_DURABLE_TOPIC = "test/consumer/durable/topic";
const string CONSUMER_DURABLE_ENDPOINT = "test-consumer-durable-endpoint";

// Client ACK test queues
const string ACK_SINGLE_QUEUE = "test/consumer/ack/single/queue";
const string ACK_MULTIPLE_QUEUE = "test/consumer/ack/multiple/queue";
const string NACK_REQUEUE_QUEUE = "test/consumer/nack/requeue/queue";
const string NACK_REJECT_QUEUE = "test/consumer/nack/reject/queue";
const string ACK_REDELIVERY_QUEUE = "test/consumer/ack/redelivery/queue";
const string ACK_DEFAULT_MODE_QUEUE = "test/consumer/ack/defaultmode/queue";

// Auth test queues (CONSUMER_BASIC_AUTH_QUEUE is provided through tests/Config.toml)
const string CONSUMER_TLS_QUEUE = "test/consumer/auth/tls/queue";

// Error test queues
const string ERROR_EMPTY_PAYLOAD_QUEUE = "test/error/empty/payload/queue";
const string ERROR_LARGE_PAYLOAD_QUEUE = "test/error/large/payload/queue";
const string ERROR_SPECIAL_CHARS_QUEUE = "test/error/special/chars/queue";

// Test timeouts
const decimal DEFAULT_RECEIVE_TIMEOUT = 5.0;
const decimal SHORT_RECEIVE_TIMEOUT = 1.0;
const decimal NO_WAIT_TIMEOUT = 0.0;

// receiveNoWait retry configs
const decimal NOWAIT_POLL_INTERVAL = 0.1;
const int NOWAIT_POLL_MAX_ATTEMPTS = 50;

// ========================================
// Data-binding test queues
// ========================================

// Service (listener) validation - never actually starts receiving, so a single shared queue suffices
const string BINDING_VALIDATION_QUEUE = "test/binding/validation/queue";

// Service (listener) data-binding queues. All positive (successful-binding) cases share one queue,
// since each test's listener fully attaches, receives, and stops before the next one starts. Negative
// (mismatch) cases each keep their own dedicated queue: a failed data-binding attempt deliberately
// leaves the message unacknowledged (see SolaceMessageListener.deliver), so a shared queue would let a
// poisoned, redeliverable message leak into an unrelated later test.
const string BINDING_SVC_POSITIVE_QUEUE = "test/binding/service/positive/queue";
const string BINDING_SVC_MISMATCH_STRING_QUEUE = "test/binding/service/mismatch/string/queue";
const string BINDING_SVC_MISMATCH_INT_QUEUE = "test/binding/service/mismatch/int/queue";
const string BINDING_SVC_CLIENT_ACK_MISMATCH_QUEUE = "test/binding/service/clientack/mismatch/queue";
const string BINDING_SVC_CLIENT_ACK_STOPPING_QUEUE = "test/binding/service/clientack/stopping/queue";
const string BINDING_SVC_MISMATCH_RECORD_QUEUE = "test/binding/service/mismatch/record/queue";
const string BINDING_SVC_NO_ONERROR_QUEUE = "test/binding/service/noonerror/queue";

// Synchronous consumer (client) data-binding queues - same sharing rationale as above.
const string BINDING_CLIENT_POSITIVE_QUEUE = "test/binding/client/positive/queue";
const string BINDING_CLIENT_CLOSED_RECORD_QUEUE = "test/binding/client/closed-record/queue";
const string BINDING_CLIENT_NEVER_FIELD_QUEUE = "test/binding/client/never-field/queue";
const string BINDING_CLIENT_REQUIRED_FIELD_QUEUE = "test/binding/client/required-field/queue";
const string BINDING_CLIENT_MISMATCH_STRING_QUEUE = "test/binding/client/mismatch/string/queue";
const string BINDING_CLIENT_MISMATCH_INT_QUEUE = "test/binding/client/mismatch/int/queue";
const string BINDING_CLIENT_ACK_MISMATCH_QUEUE = "test/binding/client/clientack/mismatch/queue";
const string BINDING_CLIENT_ACK_NOWAIT_MISMATCH_QUEUE = "test/binding/client/clientack/nowait/mismatch/queue";
const string BINDING_CLIENT_MISMATCH_RECORD_QUEUE = "test/binding/client/mismatch/record/queue";

// Producer round-trip data-binding queue - all cases are positive round-trips, so they share one queue.
const string BINDING_PRODUCER_QUEUE = "test/binding/producer/queue";
