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

package org.apache.ignite.internal.partition.replicator.handlers;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.replicator.TablePartitionId;
import org.apache.ignite.internal.tx.TxManager;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.apache.ignite.internal.tx.impl.TxRecoveryEngine;
import org.apache.ignite.internal.tx.message.TxRecoveryMessage;
import org.apache.ignite.internal.tx.storage.state.TxStatePartitionStorage;
import org.junit.jupiter.api.Test;

class RecoveryRequesterCleanupTest {
    @Test
    void requesterCleanupUsesResolvedCommitAndIsAwaited() {
        UUID tx = UUID.randomUUID();
        UUID requester = UUID.randomUUID();
        TablePartitionId group = new TablePartitionId(1, 0);
        HybridTimestamp committed = new HybridTimestamp(1000, 0);
        TxRecoveryEngine recovery = mock(TxRecoveryEngine.class);
        InternalClusterNode local = mock(InternalClusterNode.class);
        when(local.name()).thenReturn("commit-node");
        when(recovery.triggerTxRecovery(eq(tx), eq(group), eq("commit-node"), isNull(), eq(requester)))
                .thenReturn(CompletableFuture.completedFuture(TxStateMeta.builder(TxState.COMMITTED)
                        .commitTimestamp(committed).build()));
        CompletableFuture<Void> cleanup = new CompletableFuture<>();
        when(recovery.runCleanupOnNode(group, tx, requester, true, committed)).thenReturn(cleanup);
        TxRecoveryMessage request = mock(TxRecoveryMessage.class);
        when(request.txId()).thenReturn(tx);
        TxRecoveryMessageHandler handler = new TxRecoveryMessageHandler(
                mock(TxStatePartitionStorage.class), group, recovery, mock(TxManager.class), local);
        CompletableFuture<?> finished = handler.handle(request, requester);
        assertFalse(finished.isDone());
        verify(recovery).runCleanupOnNode(group, tx, requester, true, committed);
        cleanup.complete(null);
        assertTrue(finished.isDone());
    }
}
