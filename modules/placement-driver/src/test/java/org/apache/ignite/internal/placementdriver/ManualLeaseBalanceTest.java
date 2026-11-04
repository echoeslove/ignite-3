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

package org.apache.ignite.internal.placementdriver;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ignite.internal.cluster.management.topology.api.LogicalNode;
import org.apache.ignite.internal.cluster.management.topology.api.LogicalTopologyService;
import org.apache.ignite.internal.cluster.management.topology.api.LogicalTopologySnapshot;
import org.apache.ignite.internal.failure.FailureProcessor;
import org.apache.ignite.internal.hlc.ClockService;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.metastorage.MetaStorageManager;
import org.apache.ignite.internal.metastorage.dsl.Condition;
import org.apache.ignite.internal.metastorage.dsl.Operation;
import org.apache.ignite.internal.network.ClusterService;
import org.apache.ignite.internal.network.MessagingService;
import org.apache.ignite.internal.partitiondistribution.Assignment;
import org.apache.ignite.internal.partitiondistribution.TokenizedAssignments;
import org.apache.ignite.internal.partitiondistribution.TokenizedAssignmentsImpl;
import org.apache.ignite.internal.placementdriver.leases.Lease;
import org.apache.ignite.internal.placementdriver.leases.LeaseBatch;
import org.apache.ignite.internal.placementdriver.leases.LeaseTracker;
import org.apache.ignite.internal.placementdriver.leases.Leases;
import org.apache.ignite.internal.replicator.ReplicationGroupId;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.replicator.configuration.ReplicationConfiguration;
import org.apache.ignite.network.NetworkAddress;
import org.junit.jupiter.api.Test;

class ManualLeaseBalanceTest {
    private final MetaStorageManager storage = mock(MetaStorageManager.class);

    private LeaseUpdater updater() throws Exception {
        ClusterService cluster = mock(ClusterService.class);
        when(cluster.messagingService()).thenReturn(mock(MessagingService.class));
        List<LogicalNode> nodes = List.of(new LogicalNode(UUID.randomUUID(), "a", new NetworkAddress("127.0.0.1", 11000)),
                new LogicalNode(UUID.randomUUID(), "b", new NetworkAddress("127.0.0.1", 11001)));
        LogicalTopologyService topology = mock(LogicalTopologyService.class);
        when(topology.logicalTopologyOnLeader()).thenReturn(completedFuture(new LogicalTopologySnapshot(1, nodes)));
        ClockService clock = mock(ClockService.class);
        when(clock.now()).thenReturn(new HybridTimestamp(1000, 0));
        Map<ReplicationGroupId, Lease> leases = new HashMap<>();
        Map<ReplicationGroupId, TokenizedAssignments> stable = new HashMap<>();
        for (int i = 0; i < 6; i++) {
            ZonePartitionId group = new ZonePartitionId(1, i);
            leases.put(group, new Lease("a", nodes.get(0).id(), new HybridTimestamp(100, 0),
                    new HybridTimestamp(5000, 0), true, true, null, group));
            stable.put(group, new TokenizedAssignmentsImpl(Set.of(Assignment.forPeer("a"), Assignment.forPeer("b")), 1));
        }
        LeaseTracker tracker = mock(LeaseTracker.class);
        when(tracker.leasesCurrent()).thenReturn(new Leases(leases, new LeaseBatch(leases.values()).bytes()));
        AssignmentsTracker assignments = mock(AssignmentsTracker.class);
        when(assignments.stableAssignments()).thenReturn(stable);
        when(assignments.pendingAssignments()).thenReturn(Map.of());
        LeaseUpdater result = new LeaseUpdater("a", cluster, storage, mock(FailureProcessor.class), topology,
                tracker, clock, assignments, mock(ReplicationConfiguration.class), Runnable::run);
        result.init();
        flag(result, "active").set(true);
        return result;
    }

    private static AtomicBoolean flag(LeaseUpdater updater, String name) throws Exception {
        Field field = LeaseUpdater.class.getDeclaredField(name);
        field.setAccessible(true);
        return (AtomicBoolean) field.get(updater);
    }

    @Test
    void rejectedConcurrentRequestsCannotReleaseAnotherRequestsOwnership() throws Exception {
        LeaseUpdater updater = updater();
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        when(storage.invoke(any(Condition.class), any(Operation.class), any(Operation.class))).thenReturn(pending);
        CompletableFuture<Integer> first = updater.balanceLeases();
        assertThrows(CompletionException.class, () -> updater.balanceLeases().join());
        assertThrows(CompletionException.class, () -> updater.balanceLeases().join());
        verify(storage, times(1)).invoke(any(Condition.class), any(Operation.class), any(Operation.class));
        pending.complete(true);
        assertEquals(3, first.join());
        assertFalse(flag(updater, "balanceInProgress").get());
        updater.deInit();
    }

    @Test
    void roleLossAndCallerCancellationDoNotAbandonAnUnknownCommit() throws Exception {
        LeaseUpdater updater = updater();
        CompletableFuture<Boolean> pending = new CompletableFuture<>();
        when(storage.invoke(any(Condition.class), any(Operation.class), any(Operation.class))).thenReturn(pending);
        CompletableFuture<Integer> response = updater.balanceLeases();
        response.cancel(false);
        flag(updater, "active").set(false);
        assertThrows(CompletionException.class, () -> updater.balanceLeases().join());
        assertTrue(flag(updater, "balanceInProgress").get());
        pending.complete(true);
        assertFalse(flag(updater, "balanceInProgress").get());
        updater.deInit();
    }

    @Test
    void casConflictIsNotReportedAsSuccessfulTransfer() throws Exception {
        LeaseUpdater updater = updater();
        when(storage.invoke(any(Condition.class), any(Operation.class), any(Operation.class))).thenReturn(completedFuture(false));
        assertThrows(CompletionException.class, () -> updater.balanceLeases().join());
        assertFalse(flag(updater, "balanceInProgress").get());
        updater.deInit();
    }
}
