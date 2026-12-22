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

package io.ballerina.lib.solace.jms.listener;

import io.ballerina.lib.solace.jms.CommonUtils;
import io.ballerina.lib.solace.jms.observability.SolaceJmsEventObserver;
import io.ballerina.lib.solace.jms.observability.SolaceJmsPendingWork;
import io.ballerina.lib.solace.jms.observability.SolaceJmsTracingUtil;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObserverContext;

import java.util.Objects;

import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.Session;

/**
 * Native class for the Ballerina Solace Caller.
 */
public class Caller {
    static final String NATIVE_MESSAGE = "native.message";
    static final String NATIVE_SESSION = "native.session";

    private Caller() {
    }

    public static Object commit(Environment env, BObject caller) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(caller);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) caller.getNativeData(NATIVE_SESSION);
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        try {
            nativeSession.commit();
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.committed(work, null), false, work);
        } catch (JMSException exception) {
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.committed(work, exception), true, work);
            return CommonUtils.createError(
                    String.format("Error while committing the transaction: %s", exception.getMessage()), exception);
        }
        return null;
    }

    public static Object rollback(Environment env, BObject caller) {
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(caller);
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, observer);
        Session nativeSession = (Session) caller.getNativeData(NATIVE_SESSION);
        SolaceJmsPendingWork work = observer.beginTransactionEnd();
        try {
            nativeSession.rollback();
            SolaceJmsTracingUtil.traceTransactionEnd(callContext, observer.rolledBack(work, null), false, work);
        } catch (JMSException exception) {
            observer.rolledBack(work, exception);
            return CommonUtils.createError(
                    String.format("Error while rolling back the transaction: %s", exception.getMessage()),
                    exception);
        }
        return null;
    }

    public static Object ack(Environment env, BObject caller, BMap<BString, Object> message) {
        ObserverContext callContext = SolaceJmsTracingUtil.startCall(env, SolaceJmsEventObserver.of(caller));
        // The acknowledgement goes to the session the message came from
        SolaceJmsEventObserver observer = SolaceJmsEventObserver.of(message);
        try {
            Object nativeMessage = message.getNativeData(NATIVE_MESSAGE);
            if (Objects.nonNull(nativeMessage)) {
                Message jmsMessage = (Message) nativeMessage;
                SolaceJmsPendingWork work = observer.beginAcknowledge();
                try {
                    jmsMessage.acknowledge();
                } catch (JMSException exception) {
                    SolaceJmsTracingUtil.traceAcknowledge(callContext, jmsMessage,
                            observer.acknowledged(work, exception), work);
                    throw exception;
                }
                SolaceJmsTracingUtil.traceAcknowledge(callContext, jmsMessage, observer.acknowledged(work, null),
                        work);
            }
        } catch (JMSException exception) {
            return CommonUtils.createError(
                    String.format("Error occurred while sending acknowledgement for the message: %s",
                            exception.getMessage()), exception);
        }
        return null;
    }
}
