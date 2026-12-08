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

package io.ballerina.lib.solace.caller;

import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.transaction.TransactedSession;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.lib.solace.consumer.MessageConverter;
import io.ballerina.lib.solace.observability.SolaceEventConstants;
import io.ballerina.lib.solace.observability.SolaceEventObserver;
import io.ballerina.lib.solace.observability.SolaceEventTracingUtil;
import io.ballerina.lib.solace.observability.SolaceMetricsUtil;
import io.ballerina.lib.solace.observability.SolaceTransactionTrace;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObserverContext;

import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

import static io.ballerina.lib.solace.common.Constants.NATIVE_AUTO_ACK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_LOCK;
import static io.ballerina.lib.solace.common.Constants.NATIVE_TX_SESSION;
import static io.ballerina.lib.solace.observability.SolaceMetricsUtil.reportConsumerFailure;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_ACKNOWLEDGE;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_COMMIT;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_NACK;
import static io.ballerina.lib.solace.observability.SolaceObservabilityConstants.ERROR_TYPE_ROLLBACK;

/**
 * Caller actions - interop for the Ballerina Solace {@code Caller} supplied to a service's {@code onMessage} method.
 * Provides explicit acknowledgement / negative-acknowledgement of the received message and transaction control on the
 * listener's transacted session.
 */
public class CallerActions {

    private static final Logger LOGGER = Logger.getLogger(CallerActions.class.getName());
    private static final String TRANSACTED_SETTLE_WARNING =
            "%s is ignored on a transacted listener connection; message settlement is controlled by "
                    + "commit()/rollback().";
    private static final String TRANSACTED_NACK_ERROR =
            "nack() has no effect on a transacted listener connection; JCSMP's settle() is a documented no-op "
                    + "on transacted flows. Use caller->rollback() to have the broker redeliver the message, or "
                    + "caller->commit() to accept it.";

    private static final String AUTO_ACK_SETTLE_WARNING =
            "%s is ignored for a service in AUTO_ACK mode; the listener settles the message after onMessage returns.";

    private static boolean isTransacted(BObject caller) {
        return caller.getNativeData(NATIVE_TX_SESSION) != null;
    }

    private static boolean isAutoAck(BObject caller) {
        return Boolean.TRUE.equals(caller.getNativeData(NATIVE_AUTO_ACK));
    }

    /**
     * Acknowledge a message (CLIENT_ACK mode).
     *
     * @param env     the Ballerina environment, used to yield the strand while waiting
     * @param caller  the Ballerina caller object
     * @param message the Ballerina message to acknowledge
     * @return null on success, BError on failure
     */
    public static BError ack(Environment env, BObject caller, BMap<BString, Object> message) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(caller);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        if (isTransacted(caller)) {
            LOGGER.warning(String.format(TRANSACTED_SETTLE_WARNING, "ack()"));
            return null;
        }
        if (isAutoAck(caller)) {
            LOGGER.warning(String.format(AUTO_ACK_SETTLE_WARNING, "ack()"));
            return null;
        }
        XMLMessage settlingMessage = null;
        try {
            XMLMessage nativeMessage = MessageConverter.extractNativeMessage(message);
            if (nativeMessage == null) {
                return reportConsumerFailure(caller, ERROR_TYPE_ACKNOWLEDGE,
                        "Cannot acknowledge: native message not found");
            }
            SolaceEventTracingUtil.traceSettlement(callContext, SolaceEventConstants.OUTCOME_ACCEPTED, nativeMessage,
                    message);
            eventObserver.settling(nativeMessage);
            settlingMessage = nativeMessage;
            Object result = CommonUtils.executeBlocking(env, eventObserver.queuedLocally(nativeMessage::ackMessage));
            if (result instanceof BError bError) {
                SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_ACKNOWLEDGE);
                eventObserver.settled(nativeMessage, SolaceEventConstants.OUTCOME_ACCEPTED, bError);
                return bError;
            }
            SolaceMetricsUtil.reportAck(caller);
            eventObserver.settled(nativeMessage, SolaceEventConstants.OUTCOME_ACCEPTED, null);
            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            eventObserver.settledOnCancel(settlingMessage, SolaceEventConstants.OUTCOME_ACCEPTED, e.taskCompleted(),
                    e.taskResult(), e.panic());
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_ACKNOWLEDGE);
            return CommonUtils.createError("Failed to acknowledge message", e);
        }
    }

    /**
     * Negatively acknowledge a message (NACK).
     *
     * @param env     the Ballerina environment, used to yield the strand while waiting
     * @param caller  the Ballerina caller object
     * @param message the Ballerina message to NACK
     * @param requeue if true, use FAILED outcome (requeue); if false, use REJECTED outcome (DMQ)
     * @return null on success, BError on failure
     */
    public static BError nack(Environment env, BObject caller, BMap<BString, Object> message, boolean requeue) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(caller);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        String eventOutcome = requeue ? SolaceEventConstants.OUTCOME_RELEASED : SolaceEventConstants.OUTCOME_REJECTED;
        if (isTransacted(caller)) {
            return reportConsumerFailure(caller, ERROR_TYPE_NACK, TRANSACTED_NACK_ERROR);
        }
        if (isAutoAck(caller)) {
            LOGGER.warning(String.format(AUTO_ACK_SETTLE_WARNING, "nack()"));
            return null;
        }
        XMLMessage settlingMessage = null;
        try {
            XMLMessage nativeMessage = MessageConverter.extractNativeMessage(message);
            if (nativeMessage == null) {
                return reportConsumerFailure(caller, ERROR_TYPE_NACK, "Cannot NACK: native message not found");
            }
            SolaceEventTracingUtil.traceSettlement(callContext, eventOutcome, nativeMessage, message);
            eventObserver.settling(nativeMessage);
            settlingMessage = nativeMessage;
            Object result = CommonUtils.executeBlocking(env, eventObserver.queuedLocally(() -> {
                XMLMessage.Outcome outcome = requeue ? XMLMessage.Outcome.FAILED : XMLMessage.Outcome.REJECTED;
                nativeMessage.settle(outcome);
            }));
            if (result instanceof BError bError) {
                SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_NACK);
                eventObserver.settled(nativeMessage, eventOutcome, bError);
                return bError;
            }
            SolaceMetricsUtil.reportNack(caller, requeue);
            eventObserver.settled(nativeMessage, eventOutcome, null);
            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            eventObserver.settledOnCancel(settlingMessage, eventOutcome, e.taskCompleted(), e.taskResult(),
                    e.panic());
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_NACK);
            return CommonUtils.createError("Failed to NACK message", e);
        }
    }

    /**
     * Commit the current transaction. Only valid when the listener connection is transacted.
     *
     * @param env    the Ballerina environment, used to yield the strand while waiting
     * @param caller the Ballerina caller object
     * @return null on success, BError on failure
     */
    public static BError commit(Environment env, BObject caller) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(caller);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        TransactedSession txSession = (TransactedSession) caller.getNativeData(NATIVE_TX_SESSION);
        if (txSession == null) {
            return reportConsumerFailure(caller, ERROR_TYPE_COMMIT,
                    "commit() can only be called when the listener connection is transacted. "
                            + "Set transacted = true on the listener configuration to enable transactions.");
        }
        SolaceTransactionTrace.Pending transaction = new SolaceTransactionTrace.Pending();
        try {
            ReentrantLock txLock = (ReentrantLock) caller.getNativeData(NATIVE_TX_LOCK);
            Object result = CommonUtils.executeBlocking(env, CommonUtils.serialized(txLock,
                    SolaceTransactionTrace.ending(caller, transaction,
                            eventObserver.reachingBroker(txSession::commit))));
            SolaceTransactionTrace.finish(transaction.ended(), callContext, true, result instanceof BError);
            if (result instanceof BError bError) {
                SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_COMMIT);
                return bError;
            }
            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            if (e.taskCompleted()) {
                SolaceTransactionTrace.finish(transaction.ended(), callContext, true, e.taskResult() instanceof BError);
            }
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_COMMIT);
            return CommonUtils.createError("Failed to commit transaction", e);
        }
    }

    /**
     * Rollback the current transaction. Only valid when the listener connection is transacted.
     *
     * @param env    the Ballerina environment, used to yield the strand while waiting
     * @param caller the Ballerina caller object
     * @return null on success, BError on failure
     */
    public static BError rollback(Environment env, BObject caller) {
        SolaceEventObserver eventObserver = SolaceEventObserver.of(caller);
        ObserverContext callContext = SolaceEventTracingUtil.startCall(env, eventObserver);
        TransactedSession txSession = (TransactedSession) caller.getNativeData(NATIVE_TX_SESSION);
        if (txSession == null) {
            return reportConsumerFailure(caller, ERROR_TYPE_ROLLBACK,
                    "rollback() can only be called when the listener connection is transacted. "
                            + "Set transacted = true on the listener configuration to enable transactions.");
        }
        SolaceTransactionTrace.Pending transaction = new SolaceTransactionTrace.Pending();
        try {
            ReentrantLock txLock = (ReentrantLock) caller.getNativeData(NATIVE_TX_LOCK);
            Object result = CommonUtils.executeBlocking(env, CommonUtils.serialized(txLock,
                    SolaceTransactionTrace.ending(caller, transaction,
                            eventObserver.reachingBroker(txSession::rollback))));
            SolaceTransactionTrace.finish(transaction.ended(), callContext, false, result instanceof BError);
            if (result instanceof BError bError) {
                SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_ROLLBACK);
                return bError;
            }
            return null;
        } catch (CommonUtils.StrandCancelledException e) {
            if (e.taskCompleted()) {
                SolaceTransactionTrace.finish(transaction.ended(), callContext, false,
                        e.taskResult() instanceof BError);
            }
            throw e.panic();
        } catch (Exception e) {
            SolaceMetricsUtil.reportConsumerError(caller, ERROR_TYPE_ROLLBACK);
            return CommonUtils.createError("Failed to rollback transaction", e);
        }
    }
}
