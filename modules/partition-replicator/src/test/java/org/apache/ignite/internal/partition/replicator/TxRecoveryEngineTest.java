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

package org.apache.ignite.internal.partition.replicator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.network.ClusterNodeResolver;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.partition.replicator.handlers.TxStateCommitPartitionReplicaRequestHandler;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.replicator.message.ReplicaMessagesFactory;
import org.apache.ignite.internal.tx.TxManager;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.apache.ignite.internal.tx.impl.PlacementDriverHelper;
import org.apache.ignite.internal.tx.impl.TxMessageSender;
import org.apache.ignite.internal.tx.impl.TxRecoveryEngine;
import org.apache.ignite.internal.tx.message.TxStateCommitPartitionRequest;
import org.apache.ignite.internal.tx.storage.state.TxStatePartitionStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Regression coverage for the recovery target and final-outcome backports. */
class TxRecoveryEngineTest {
    private final UUID txId = UUID.randomUUID();
    private final UUID localId = UUID.randomUUID();
    private final UUID requesterId = UUID.randomUUID();
    private final ZonePartitionId group = new ZonePartitionId(20, 0);
    private final TxManager manager = mock(TxManager.class);
    private final ClusterNodeResolver resolver = mock(ClusterNodeResolver.class);
    private final InternalClusterNode local = mock(InternalClusterNode.class);
    private TxRecoveryEngine engine;

    @BeforeEach
    void setup() {
        when(local.id()).thenReturn(localId);
        when(local.name()).thenReturn("commit-node");
        when(resolver.getConsistentIdById(requesterId)).thenReturn("requester-node");
        when(manager.finish(any(), eq(group), eq(false), eq(false), eq(true), anyMap(), eq(txId)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(manager.cleanup(any(), any(String.class), any(), org.mockito.ArgumentMatchers.anyBoolean(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        engine = new TxRecoveryEngine(manager, resolver);
    }

    @Test
    void cleansCommitNodeAndActualRecoveryRequester() {
        TxStateMeta meta = new TxStateMeta(TxState.ABORTED, null, group, null, null, null);
        when(manager.stateMeta(txId)).thenReturn(meta);
        assertEquals(meta, engine.triggerTxRecovery(txId, group, "commit-node", group, requesterId).join());
        verify(manager).cleanup(group, "commit-node", txId, false, null);
        verify(manager).cleanup(group, "requester-node", txId, false, null);
        verify(manager).finish(any(), eq(group), eq(false), eq(false), eq(true),
                argThat(enlisted -> "commit-node".equals(enlisted.get(group).primaryNodeConsistentId())), eq(txId));
    }

    @Test
    void preservesActualCommittedOutcomeAfterRecoveryRace() {
        HybridTimestamp timestamp = new HybridTimestamp(1000, 0);
        TxStateMeta meta = new TxStateMeta(TxState.COMMITTED, null, group, timestamp, null, null);
        when(manager.stateMeta(txId)).thenReturn(meta);
        when(manager.finish(any(), eq(group), eq(false), eq(false), eq(true), anyMap(), eq(txId)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("concurrent commit")));
        assertEquals(meta, engine.triggerTxRecovery(txId, group, "commit-node", group, requesterId).join());
        verify(manager).cleanup(group, "commit-node", txId, true, timestamp);
        verify(manager).cleanup(group, "requester-node", txId, true, timestamp);
    }

    @Test
    void cleanupWithoutSenderGroupOnlyTargetsCommitNode() {
        when(manager.stateMeta(txId)).thenReturn(new TxStateMeta(TxState.ABORTED, null, group, null, null, null));
        engine.triggerTxRecovery(txId, group, "commit-node", null, localId).join();
        verify(manager).cleanup(group, "commit-node", txId, false, null);
        verify(resolver, never()).getConsistentIdById(localId);
    }

    @Test
    void missingRequesterDoesNotLoseCommitCleanup() {
        when(resolver.getConsistentIdById(requesterId)).thenReturn(null);
        when(manager.stateMeta(txId)).thenReturn(new TxStateMeta(TxState.ABORTED, null, group, null, null, null));
        engine.triggerTxRecovery(txId, group, "commit-node", group, requesterId).join();
        verify(manager).cleanup(group, "commit-node", txId, false, null);
        verify(manager, never()).cleanup(group, "requester-node", txId, false, null);
    }

    @Test
    void recoveryFailureIsNotConvertedToNullSuccess() {
        when(manager.finish(any(), eq(group), eq(false), eq(false), eq(true), anyMap(), eq(txId)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("finish failed")));
        assertThrows(CompletionException.class, () -> engine.triggerTxRecovery(txId, group, "commit-node", group, requesterId).join());
    }

    @Test
    void stateRequestForwardsNetworkRequester() {
        TxRecoveryEngine recovery = mock(TxRecoveryEngine.class);
        TxStateMeta meta = new TxStateMeta(TxState.ABORTED, null, group, null, null, null);
        when(recovery.triggerTxRecovery(txId, group, "commit-node", null, requesterId)).thenReturn(CompletableFuture.completedFuture(meta));
        TxStateCommitPartitionRequest request = mock(TxStateCommitPartitionRequest.class);
        when(request.txId()).thenReturn(txId);
        when(request.groupId()).thenReturn(new ReplicaMessagesFactory().zonePartitionIdMessage().zoneId(20).partitionId(0).build());
        when(manager.stateMeta(txId)).thenReturn(new TxStateMeta(TxState.ABANDONED, null, group, null, null, null));
        var handler = new TxStateCommitPartitionReplicaRequestHandler(
                mock(TxStatePartitionStorage.class), manager, resolver, recovery, mock(TxMessageSender.class),
                mock(PlacementDriverHelper.class), group, local);
        assertEquals(meta, handler.handle(request, requesterId).join());
        verify(recovery).triggerTxRecovery(txId, group, "commit-node", null, requesterId);
    }

    @Test
    void cleanupFailureMustNotBeReportedAsRecovered() {
        when(manager.stateMeta(txId)).thenReturn(new TxStateMeta(TxState.ABORTED, null, group, null, null, null));
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        when(manager.cleanup(group, "commit-node", txId, false, null)).thenReturn(cleanup);
        var recovered = engine.triggerTxRecovery(txId, group, "commit-node", group, requesterId);
        org.junit.jupiter.api.Assertions.assertFalse(recovered.isDone());
        cleanup.completeExceptionally(new IllegalStateException("cleanup failed"));
        assertThrows(CompletionException.class, recovered::join);
    }
}
