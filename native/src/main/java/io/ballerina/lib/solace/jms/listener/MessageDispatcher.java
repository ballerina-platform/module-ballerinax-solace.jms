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

import io.ballerina.lib.solace.jms.BallerinaSolaceDatabindingException;
import io.ballerina.lib.solace.jms.BallerinaSolaceException;
import io.ballerina.lib.solace.jms.CommonUtils;
import io.ballerina.lib.solace.jms.ModuleUtils;
import io.ballerina.lib.solace.jms.consumer.MessageConverter;
import io.ballerina.lib.solace.jms.observability.SolaceJmsEventObserver;
import io.ballerina.lib.solace.jms.observability.SolaceJmsObservabilityConstants;
import io.ballerina.lib.solace.jms.observability.SolaceJmsPendingWork;
import io.ballerina.lib.solace.jms.observability.SolaceJmsTracingUtil;
import io.ballerina.runtime.api.Runtime;
import io.ballerina.runtime.api.concurrent.StrandMetadata;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.types.Parameter;
import io.ballerina.runtime.api.types.RemoteMethodType;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserverContext;

import java.io.PrintStream;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.Session;

import static io.ballerina.lib.solace.jms.listener.Caller.NATIVE_SESSION;

/**
 * A {MessageDispatcher} dispatches JMS messages into the Solace service.
 */
public class MessageDispatcher {
    private static final PrintStream ERR_OUT = System.err;
    private static final String ON_ERROR_METHOD = "onError";
    private static final String ON_MESSAGE_METHOD = "onMessage";
    private static final String BCALLER_NAME = "Caller";

    private final Runtime ballerinaRuntime;
    private final Service nativeService;
    private final Session session;
    private final SolaceJmsEventObserver observer;
    private final OnErrorCallback onErrorCallback = new OnErrorCallback();

    MessageDispatcher(Runtime ballerinaRuntime, Service nativeService, Session session,
                      SolaceJmsEventObserver observer) {
        this.ballerinaRuntime = ballerinaRuntime;
        this.nativeService = nativeService;
        this.session = session;
        this.observer = observer;
    }

    public void onMessage(Message message, OnMsgCallback onMsgCallback, SolaceJmsPendingWork work) {
        Thread.startVirtualThread(() -> {
            try {
                boolean isConcurrentSafe = nativeService.isOnMessageMethodIsolated();
                Object[] params = getOnMessageParams(message);
                StrandMetadata metadata = new StrandMetadata(isConcurrentSafe,
                        observedProperties(SolaceJmsObservabilityConstants.HANDLER_ON_MESSAGE, message, work));
                Object result = ballerinaRuntime.callMethod(
                        nativeService.getConsumerService(), ON_MESSAGE_METHOD, metadata, params);
                onMsgCallback.notifySuccess(result);
            } catch (BError e) {
                onMsgCallback.notifyFailure(e);
                onError(e, message);
            } catch (BallerinaSolaceDatabindingException e) {
                BError bError = CommonUtils.createError(e.getMessage(), e);
                onMsgCallback.notifyFailure(bError);
                onError(e, message);
            } catch (JMSException | BallerinaSolaceException e) {
                BError bError = CommonUtils.createError(
                        "Unexpected error occurred while receiving messages from the broker: " + e.getMessage(), e);
                onMsgCallback.notifyFailure(bError);
                onError(e, message);
            }
        });
    }

    // The strand properties the runtime starts the span and the metrics of a handler run from
    private Map<String, Object> observedProperties(String handlerName, Message message, SolaceJmsPendingWork work) {
        ObserverContext context = SolaceJmsTracingUtil.createHandlerContext(observer, handlerName, message, work);
        if (context == null) {
            return null;
        }
        // Mutable: the runtime writes the observer context back into the strand properties when the call ends
        Map<String, Object> properties = new HashMap<>();
        properties.put(ObservabilityConstants.KEY_OBSERVER_CONTEXT, context);
        return properties;
    }

    private Object[] getOnMessageParams(Message message) throws JMSException, BallerinaSolaceException {
        Parameter[] parameters = this.nativeService.getOnMessageMethod().getParameters();
        Object[] args = new Object[parameters.length];
        int idx = 0;
        for (Parameter param : parameters) {
            Type referredType = TypeUtils.getReferredType(param.type);
            switch (referredType.getTag()) {
                case TypeTags.OBJECT_TYPE_TAG:
                    args[idx++] = getCaller();
                    break;
                case TypeTags.RECORD_TYPE_TAG:
                    args[idx++] = toBallerinaMessage(message, referredType);
                    break;
            }
        }
        return args;
    }

    private BMap<BString, Object> toBallerinaMessage(Message message, Type type)
            throws JMSException, BallerinaSolaceException {
        long startNanos = System.nanoTime();
        BMap<BString, Object> ballerinaMessage;
        try {
            ballerinaMessage = MessageConverter.toBallerinaMessage(message, ValueCreator.createTypedescValue(type));
        } catch (Throwable t) {
            observer.bound(startNanos, t);
            observer.skipped(SolaceJmsObservabilityConstants.REASON_VALIDATION_FAILED);
            throw t;
        }
        observer.bound(startNanos, null);
        observer.shareWith(ballerinaMessage);
        return ballerinaMessage;
    }

    private BObject getCaller() {
        BObject caller = ValueCreator.createObjectValue(ModuleUtils.getModule(), BCALLER_NAME);
        caller.addNativeData(NATIVE_SESSION, session);
        observer.shareWith(caller);
        return caller;
    }

    public void onError(Throwable t) {
        onError(t, null);
    }

    private void onError(Throwable t, Message message) {
        Thread.startVirtualThread(() -> {
            try {
                ERR_OUT.println("Unexpected error occurred while message processing: " + t.getMessage());
                Optional<RemoteMethodType> onError = nativeService.getOnError();
                if (onError.isEmpty()) {
                    t.printStackTrace();
                    return;
                }
                BError error = CommonUtils.createError("Failed to fetch the message", t);
                boolean isConcurrentSafe = nativeService.isOnErrorMethodIsolated();
                StrandMetadata metadata = new StrandMetadata(isConcurrentSafe,
                        observedProperties(SolaceJmsObservabilityConstants.HANDLER_ON_ERROR, message, null));
                Object result = ballerinaRuntime.callMethod(
                        nativeService.getConsumerService(), ON_ERROR_METHOD, metadata, error);
                onErrorCallback.notifySuccess(result);
            } catch (BError err) {
                onErrorCallback.notifyFailure(err);
            }
        });
    }
}
