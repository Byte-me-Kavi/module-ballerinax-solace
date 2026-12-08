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

import com.solacesystems.jcsmp.XMLMessage;
import com.solacesystems.jcsmp.transaction.TransactionResultUnknownException;
import io.ballerina.lib.solace.common.CommonUtils;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.observability.ObserverContext;

import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * The operations made in the current transaction of one transacted session: the messages received in it, settled by
 * its commit or rollback, and the spans of every send and receive, which the commit or rollback links to. A listener's
 * services share its transacted session, so they share one trace.
 */
public final class SolaceTransactionTrace {

    private static final Logger LOGGER = Logger.getLogger(SolaceTransactionTrace.class.getName());
    private static final String NATIVE_DATA_KEY = "SolaceTransactionTrace";

    private record Received(SolaceEventObserver observer, XMLMessage message) {
    }

    private List<Received> received = new ArrayList<>();
    // A message's link source: the receive or handler span that handed it out, or the send span that sent it
    private List<Object> spanSources = new ArrayList<>();
    private int operations;

    /**
     * Attaches a new trace to the Ballerina object that owns a transacted session.
     */
    public static void attach(BObject object) {
        object.addNativeData(NATIVE_DATA_KEY, new SolaceTransactionTrace());
    }

    /**
     * Shares the trace of one Ballerina object with another, such as a listener's with the Caller of a service.
     */
    public static void share(BObject from, BObject to) {
        Object trace = from.getNativeData(NATIVE_DATA_KEY);
        if (trace instanceof SolaceTransactionTrace) {
            to.addNativeData(NATIVE_DATA_KEY, trace);
        }
    }

    /**
     * Returns the trace of a Ballerina object, or {@code null} when its session is not transacted.
     */
    public static SolaceTransactionTrace of(BObject object) {
        Object trace = object == null ? null : object.getNativeData(NATIVE_DATA_KEY);
        return trace instanceof SolaceTransactionTrace solaceTransactionTrace ? solaceTransactionTrace : null;
    }

    /**
     * Records a message received in the transaction.
     *
     * @param spanSource the span that handed it out, see {@link SolaceEventTracingUtil#spanContextOf(Object)}
     */
    public synchronized void received(SolaceEventObserver observer, XMLMessage message, Object spanSource) {
        operations++;
        // Past the cap a message is not tracked in flight either, so its settlement is not counted
        if (received.size() < SolaceEventConstants.MAX_TRACKED_MESSAGES) {
            received.add(new Received(observer, message));
        }
        addSpanSource(spanSource);
    }

    /**
     * Records a message sent in the transaction.
     */
    public synchronized void published(Object spanSource) {
        operations++;
        addSpanSource(spanSource);
    }

    private void addSpanSource(Object spanSource) {
        if (spanSource != null && spanSources.size() < SolaceEventConstants.MAX_SPAN_LINKS) {
            spanSources.add(spanSource);
        }
    }

    /**
     * Ends the current transaction and starts the next one.
     */
    public synchronized Ended end() {
        Ended ended = new Ended(received, spanSources, operations);
        received = new ArrayList<>();
        spanSources = new ArrayList<>();
        operations = 0;
        return ended;
    }

    /**
     * The transaction a commit or rollback ends, filled in once the call holds the transacted session's lock.
     */
    public static final class Pending {

        private volatile Ended ended;

        /**
         * The ended transaction, or {@code null} when the call did not reach it or the session is not transacted.
         */
        public Ended ended() {
            return ended;
        }
    }

    /**
     * Wraps a commit or rollback so it ends the transaction of a Ballerina object's transacted session as its first
     * step. Run the result under the session's lock: a send or receive recorded under the same lock then belongs to
     * the transaction the broker commits or rolls back with it. What the call throws is kept, see
     * {@link #capturing}.
     */
    public static CommonUtils.RunnableWithException ending(BObject owner, Pending pending,
                                                           CommonUtils.RunnableWithException task) {
        SolaceTransactionTrace trace = of(owner);
        return trace == null ? task : trace.ending(pending, task);
    }

    CommonUtils.RunnableWithException ending(Pending pending, CommonUtils.RunnableWithException task) {
        return () -> {
            Ended ended = end();
            pending.ended = ended;
            capturing(ended, task).run();
        };
    }

    /**
     * Records the result of a commit or rollback: the messages received in the transaction are settled, accepted by
     * a commit and released by a rollback or a failed commit, which the broker rolls back. The runtime's span of the
     * call is tagged and linked to every operation of the transaction.
     */
    public static void finish(Ended ended, ObserverContext callContext, boolean commit, boolean failed) {
        if (ended == null) {
            return;
        }
        try {
            if (commit && !failed) {
                ended.settle(SolaceEventConstants.OUTCOME_ACCEPTED, SolaceEventConstants.NONE);
                SolaceEventTracingUtil.traceTransaction(callContext, SolaceEventConstants.OUTCOME_COMMITTED, null,
                        ended);
            } else if (commit && ended.resultUnknown()) {
                // The broker may have committed: nothing is counted as settled, and the span says so
                ended.forget();
                SolaceEventTracingUtil.traceTransaction(callContext, SolaceEventConstants.OUTCOME_UNKNOWN,
                        SolaceEventConstants.REASON_COMMIT_FAILED, ended);
            } else {
                String reason = commit ? SolaceEventConstants.REASON_COMMIT_FAILED : SolaceEventConstants.NONE;
                ended.settle(SolaceEventConstants.OUTCOME_RELEASED, reason);
                SolaceEventTracingUtil.traceTransaction(callContext, SolaceEventConstants.OUTCOME_ROLLED_BACK,
                        commit ? reason : null, ended);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to record the end of a Solace transaction", t);
        }
    }

    /**
     * Wraps the blocking commit or rollback so the transaction keeps what JCSMP threw: the connector's error keeps
     * only its message, and a commit whose result is unknown must not be reported as rolled back.
     */
    public static CommonUtils.RunnableWithException capturing(Ended ended, CommonUtils.RunnableWithException task) {
        if (ended == null) {
            return task;
        }
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                ended.failure = e;
                throw e;
            }
        };
    }

    /**
     * A transaction that a commit or rollback ended.
     */
    public static final class Ended {

        private static final int MAX_CAUSE_DEPTH = 10;

        private final List<Received> received;
        private final List<Object> spanSources;
        private final int operations;
        // What the commit or rollback threw, kept by capturing()
        private volatile Throwable failure;

        private Ended(List<Received> received, List<Object> spanSources, int operations) {
            this.received = received;
            this.spanSources = spanSources;
            this.operations = operations;
        }

        /**
         * Records the messages received in the transaction as settled.
         */
        public void settle(String outcome, String reason) {
            for (Received message : received) {
                message.observer().settledInTransaction(message.message(), outcome, reason);
            }
        }

        // The messages leave the in-flight count with no outcome, as the broker's decision is not known
        void forget() {
            for (Received message : received) {
                message.observer().settlementUnknown(message.message());
            }
        }

        boolean resultUnknown() {
            Throwable cause = failure;
            for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
                if (cause instanceof TransactionResultUnknownException) {
                    return true;
                }
                cause = cause.getCause();
            }
            return false;
        }

        List<Object> spanSources() {
            return spanSources;
        }

        /**
         * The number of sends and receives the transaction ended with.
         */
        public int operations() {
            return operations;
        }
    }
}
