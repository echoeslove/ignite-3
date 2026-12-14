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

package org.apache.ignite.internal.table.distributed.replication;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.UUID;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.storage.ReadResult;
import org.apache.ignite.internal.table.distributed.replicator.PartitionReplicaListener;
import org.junit.jupiter.api.Test;

class TxStorageResolutionSafetyTest {
    @Test
    void activeWriteIntentMustRemainPendingForReadOnlySnapshot() throws Exception {
        UUID txId = UUID.randomUUID();
        ReadResult result = mock(ReadResult.class);
        when(result.isWriteIntent()).thenReturn(true);
        when(result.transactionId()).thenReturn(txId);
        Method method = PartitionReplicaListener.class.getDeclaredMethod(
                "isWriteIntentBelongingToThisTx", ReadResult.class, UUID.class, HybridTimestamp.class);
        method.setAccessible(true);
        assertTrue((boolean) method.invoke(null, result, txId, new HybridTimestamp(1000, 0)));
    }

    @Test
    void committedTombstoneIsStillCommittedVersion() throws Exception {
        ReadResult tombstone = mock(ReadResult.class);
        when(tombstone.isEmpty()).thenReturn(true);
        when(tombstone.commitTimestamp()).thenReturn(new HybridTimestamp(1000, 0));
        Method method = PartitionReplicaListener.class.getDeclaredMethod("isCommittedVersion", ReadResult.class);
        method.setAccessible(true);
        assertTrue((boolean) method.invoke(null, tombstone));
    }

    @Test
    void explicitOperationRetainsKilledCauseAfterCleanup() throws Exception {
        org.apache.ignite.internal.tx.InternalTransaction tx = mock(org.apache.ignite.internal.tx.InternalTransaction.class);
        when(tx.rollbackAsync()).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        when(tx.failureReason()).thenReturn(new org.apache.ignite.internal.tx.TransactionKilledException(UUID.randomUUID()));
        var original = new org.apache.ignite.tx.TransactionException(
                org.apache.ignite.lang.ErrorGroups.Transactions.TX_ALREADY_FINISHED_ERR, "participant finished");
        Method post = org.apache.ignite.internal.table.distributed.storage.InternalTableImpl.class.getDeclaredMethod(
                "postEnlist", java.util.concurrent.CompletableFuture.class, boolean.class,
                org.apache.ignite.internal.tx.InternalTransaction.class, boolean.class);
        post.setAccessible(true);
        var result = (java.util.concurrent.CompletableFuture<?>) post.invoke(
                null, java.util.concurrent.CompletableFuture.failedFuture(original), false, tx, false);
        var error = org.junit.jupiter.api.Assertions.assertThrows(java.util.concurrent.CompletionException.class, result::join);
        assertTrue(org.apache.ignite.internal.util.ExceptionUtils.hasCause(
                error, org.apache.ignite.tx.RetriableTransactionException.class));
    }
}
