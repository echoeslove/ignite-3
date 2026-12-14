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

package org.apache.ignite.internal.client;

import static java.util.UUID.randomUUID;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.ignite.internal.client.proto.ProtocolBitmaskFeature.TX_COLOCATED_TABLE_ENLISTMENT;
import static org.apache.ignite.internal.hlc.HybridTimestampTracker.emptyTracker;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.ignite.internal.client.tx.ClientTransaction;
import org.apache.ignite.internal.client.tx.DirectTxUtils;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** Checks read-write routing when hotfix versions coexist. */
class ClientColocatedTableMappingTest {
    @Test
    void directWritesRequireColocatedEnlistmentOnCoordinator() {
        ClientChannel coordinator = channel("coordinator", false);
        assertFalse(transaction(coordinator).hasCommitPartition());
        when(coordinator.protocolContext().isFeatureSupported(TX_COLOCATED_TABLE_ENLISTMENT)).thenReturn(true);
        assertTrue(transaction(coordinator).hasCommitPartition());
    }

    @Test
    void routesLegacyParticipantThroughOriginalCoordinatorChannel() {
        ClientChannel coordinator = channel("coordinator", true);
        ClientChannel participant = channel("participant", false);
        ReliableChannel channels = mock(ReliableChannel.class);
        when(channels.getChannelAsync("participant")).thenReturn(completedFuture(participant));

        assertSame(coordinator, DirectTxUtils.resolveChannel(new WriteContext(emptyTracker()), channels, true,
                transaction(coordinator), new PartitionMapping(20, "participant", 2)).join());
    }

    @Test
    void routesUnavailableParticipantThroughOriginalCoordinatorChannel() {
        ClientChannel coordinator = channel("coordinator", true);
        ClientChannel fallback = channel("fallback", true);
        ReliableChannel channels = mock(ReliableChannel.class);
        when(channels.getChannelAsync("participant")).thenReturn(completedFuture(fallback));
        WriteContext context = new WriteContext(emptyTracker());

        assertSame(coordinator, DirectTxUtils.resolveChannel(context, channels, false,
                transaction(coordinator), new PartitionMapping(20, "participant", 2)).join());
        assertNull(context.enlistmentToken);
    }

    @Test
    void pinsReadOnlyRequestsToTheirOriginalCoordinatorChannel() {
        ClientChannel coordinator = channel("coordinator", true);
        ClientChannel fallback = channel("fallback", true);
        ReliableChannel channels = mock(ReliableChannel.class);
        when(channels.getChannelAsync("coordinator")).thenReturn(completedFuture(fallback));
        var transaction = new ClientTransaction(coordinator, 1, true, randomUUID(),
                new PartitionMapping(10, "coordinator", 2), randomUUID(), emptyTracker(), 0);

        assertSame(coordinator, DirectTxUtils.resolveChannel(new WriteContext(emptyTracker()), channels, false,
                transaction, new PartitionMapping(20, "fallback", 2)).join());
    }

    private static ClientChannel channel(String name, boolean supportsEnlistment) {
        ClientChannel channel = mock(ClientChannel.class, Mockito.RETURNS_DEEP_STUBS);
        when(channel.protocolContext().clusterNode().name()).thenReturn(name);
        when(channel.protocolContext().isFeatureSupported(TX_COLOCATED_TABLE_ENLISTMENT)).thenReturn(supportsEnlistment);
        return channel;
    }

    private static ClientTransaction transaction(ClientChannel coordinator) {
        return new ClientTransaction(coordinator, 1, false, randomUUID(),
                new PartitionMapping(10, "coordinator", 2), randomUUID(), emptyTracker(), 0);
    }
}
