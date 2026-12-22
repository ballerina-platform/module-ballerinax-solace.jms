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

package io.ballerina.lib.solace.jms.observability;

import io.ballerina.runtime.observability.ObserverContext;

/**
 * Observer context of an {@code event_*} metric, with the identity and server tags set. It only collects tags and is
 * never put on a strand.
 */
class SolaceJmsEventObserverContext extends ObserverContext {

    SolaceJmsEventObserverContext(String type, String serverAddress, String serverPort) {
        addTag(SolaceJmsObservabilityConstants.TAG_MODULE, SolaceJmsObservabilityConstants.MODULE_SOLACE_JMS);
        addTag(SolaceJmsObservabilityConstants.TAG_PROTOCOL, SolaceJmsObservabilityConstants.PROTOCOL_SMF);
        addTag(SolaceJmsObservabilityConstants.TAG_TYPE, type);
        addTag(SolaceJmsObservabilityConstants.TAG_SERVER_ADDRESS, serverAddress);
        addTag(SolaceJmsObservabilityConstants.TAG_SERVER_PORT, serverPort);
    }

    SolaceJmsEventObserverContext(String type, String serverAddress, String serverPort, String destinationTemplate,
                                  String destinationKind) {
        this(type, serverAddress, serverPort);
        addTag(SolaceJmsObservabilityConstants.TAG_DESTINATION_TEMPLATE, destinationTemplate);
        addTag(SolaceJmsObservabilityConstants.TAG_DESTINATION_KIND, destinationKind);
    }
}
