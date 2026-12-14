/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.internal.replicator;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.configuration.ConfigurationValue;
import org.apache.ignite.internal.hlc.ClockService;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.network.MessagingService;
import org.apache.ignite.internal.network.NetworkMessage;
import org.apache.ignite.internal.replicator.configuration.ReplicationConfiguration;
import org.apache.ignite.internal.replicator.exception.ReplicaUnavailableException;
import org.apache.ignite.internal.replicator.message.AwaitReplicaRequest;
import org.apache.ignite.internal.replicator.message.ReplicaMessagesFactory;
import org.apache.ignite.internal.replicator.message.ReplicaRequest;
import org.apache.ignite.internal.testframework.BaseIgniteAbstractTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

/** Local fast-fail must not change the legacy Primary recovery path. */
@ExtendWith(MockitoExtension.class)
class ReplicaServiceTest extends BaseIgniteAbstractTest {
    private final ReplicaMessagesFactory factory = new ReplicaMessagesFactory();

    private final MessagingService messaging = mock(MessagingService.class);

    private final InternalClusterNode node = mock(InternalClusterNode.class);

    private final ReplicaRequest request = mock(ReplicaRequest.class);

    private final ReplicationConfiguration configuration = mock(ReplicationConfiguration.class);

    @BeforeEach
    void configure() {
        lenient().when(node.name()).thenReturn("primary");
        ConfigurationValue<Long> timeout = mock(ConfigurationValue.class);
        lenient().when(configuration.rpcTimeoutMillis()).thenReturn(timeout);
        lenient().when(timeout.value()).thenReturn(60_000L);
        ConfigurationValue<Integer> retryInterval = mock(ConfigurationValue.class);
        lenient().when(configuration.replicaOperationRetryIntervalMillis()).thenReturn(retryInterval);
        lenient().when(retryInterval.value()).thenReturn(0);
        lenient().when(request.groupId()).thenReturn(factory.zonePartitionIdMessage().zoneId(1).partitionId(0).build());
    }

    @Test
    void legacyInvokeRetainsRepeatedRecovery() {
        AtomicInteger reads = new AtomicInteger();
        when(messaging.invoke(eq("primary"), any(NetworkMessage.class), anyLong())).thenAnswer(invocation -> {
            if (invocation.getArgument(1) instanceof AwaitReplicaRequest) {
                return completedFuture(factory.awaitReplicaResponse().build());
            }
            return completedFuture(reads.incrementAndGet() <= 2 ? unavailable() : success());
        });
        assertEquals("value", service(Runnable::run).invoke(node, request).join());
        assertEquals(3, reads.get());
    }

    @Test
    void localFastFailDoesNotAwaitReadiness() {
        when(messaging.invoke(eq("primary"), eq(request), anyLong())).thenAnswer(invocation -> completedFuture(unavailable()));
        CompletableFuture<Object> result = service(Runnable::run).invokeWithoutReplicaWait(node, request);
        CompletionException error = assertThrows(CompletionException.class, result::join);
        assertTrue(error.getCause() instanceof ReplicaUnavailableException);
        verify(messaging, times(1)).invoke(eq("primary"), any(NetworkMessage.class), anyLong());
    }

    private ReplicaService service(Executor executor) {
        return new ReplicaService(messaging, mock(ClockService.class), executor, configuration, null);
    }

    private NetworkMessage unavailable() {
        return factory.errorReplicaResponse().throwable(new ReplicaUnavailableException(new ZonePartitionId(1, 0), node)).build();
    }

    private NetworkMessage success() {
        return factory.replicaResponse().result("value").build();
    }
}
