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

package org.apache.ignite.internal.tx.impl;

import static org.apache.ignite.lang.ErrorGroups.Transactions.TX_PRIMARY_REPLICA_EXPIRED_ERR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import org.apache.ignite.internal.hlc.ClockService;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.placementdriver.PlacementDriver;
import org.apache.ignite.internal.placementdriver.ReplicaMeta;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.tx.DelayedAckException;
import org.apache.ignite.internal.tx.MismatchingTransactionOutcomeInternalException;
import org.apache.ignite.internal.tx.PendingTxPartitionEnlistment;
import org.apache.ignite.internal.tx.TransactionResult;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DelayedAckInflightsTest {
    @Test
    void delayedFailureRetiresInflightAndAbortsInsteadOfCommitting() {
        ClockService clock = mock(ClockService.class);
        when(clock.now()).thenReturn(new HybridTimestamp(1000, 0));
        TransactionInflights inflights = new TransactionInflights(mock(PlacementDriver.class), clock);
        UUID tx = UUID.randomUUID();
        inflights.addInflight(tx);
        TransactionInflights.ReadWriteTxContext context = inflights.lockTxForNewUpdates(tx, Map.of());
        List<Boolean> decisions = new ArrayList<>();
        CompletableFuture<Void> finished = context.performFinish(true, commit -> {
            decisions.add(commit);
            return CompletableFuture.completedFuture(null);
        });
        assertFalse(finished.isDone());
        DelayedAckException failure = new DelayedAckException(tx, new IllegalStateException("apply failed"));
        inflights.removeInflight(tx, failure);
        assertSame(failure, assertThrows(CompletionException.class, finished::join).getCause());
        assertEquals(List.of(false), decisions);
        assertEquals(0, context.inflights);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiredLeaseBypassesPendingAcksAndWaitsForRollback(boolean replacementLeaseExists) {
        List<Boolean> decisions = new ArrayList<>();
        var rollback = new CompletableFuture<Void>();
        var context = contextWithPendingAck(replacementLeaseExists ? new HybridTimestamp(990, 0) : null);

        CompletableFuture<Void> finish = context.performFinish(true, commit -> {
            decisions.add(commit);
            return rollback;
        });

        assertEquals(List.of(false), decisions);
        assertFalse(finish.isDone());

        rollback.complete(null);

        var failure = assertInstanceOf(PrimaryReplicaExpiredException.class,
                assertThrows(CompletionException.class, finish::join).getCause());
        assertEquals(TX_PRIMARY_REPLICA_EXPIRED_ERR, failure.code());
    }

    @Test
    void expiredLeaseRetainsDurableCommitOutcomeFromRollback() {
        HybridTimestamp commitTime = new HybridTimestamp(1_001, 0);
        var committed = new MismatchingTransactionOutcomeInternalException(
                "Transaction was already committed", new TransactionResult(TxState.COMMITTED, commitTime));
        var context = contextWithPendingAck(null);

        CompletableFuture<Void> finish = context.performFinish(true, commit -> {
            assertFalse(commit);
            return CompletableFuture.failedFuture(committed);
        });

        assertTrue(finish.isDone());
        assertSame(committed, assertThrows(CompletionException.class, finish::join).getCause());
    }

    @Test
    void matchingLeaseStillWaitsForPendingAcknowledgement() {
        var leaseStart = new HybridTimestamp(980, 0);
        var group = new ZonePartitionId(1, 0);
        var inflights = inflights(group, leaseStart);
        UUID tx = UUID.randomUUID();
        inflights.addInflight(tx);
        var context = inflights.lockTxForNewUpdates(tx,
                Map.of(group, new PendingTxPartitionEnlistment("primary", leaseStart.longValue(), 10)));
        List<Boolean> decisions = new ArrayList<>();

        CompletableFuture<Void> finish = context.performFinish(true, commit -> {
            decisions.add(commit);
            return CompletableFuture.completedFuture(null);
        });

        assertFalse(finish.isDone());
        assertEquals(List.of(), decisions);

        inflights.removeInflight(tx, null);
        finish.join();

        assertEquals(List.of(true), decisions);
    }

    @Test
    void leaseExpiryEventWhileWaitingForAckPreservesOutcomeException() {
        var leaseStart = new HybridTimestamp(980, 0);
        var group = new ZonePartitionId(1, 0);
        var inflights = inflights(group, leaseStart);
        UUID tx = UUID.randomUUID();
        inflights.addInflight(tx);
        var context = inflights.lockTxForNewUpdates(tx,
                Map.of(group, new PendingTxPartitionEnlistment("primary", leaseStart.longValue(), 10)));
        var rollback = new CompletableFuture<Void>();

        CompletableFuture<Void> finish = context.performFinish(true, commit -> {
            assertFalse(commit);
            return rollback;
        });
        inflights.cancelWaitingInflights(group);
        assertFalse(finish.isDone());

        rollback.complete(null);

        var failure = assertInstanceOf(MismatchingTransactionOutcomeInternalException.class,
                assertThrows(CompletionException.class, finish::join).getCause());
        assertEquals(TxState.ABORTED, failure.transactionResult().transactionState());
        assertInstanceOf(PrimaryReplicaExpiredException.class, failure.getCause());
    }

    private static TransactionInflights.ReadWriteTxContext contextWithPendingAck(@Nullable HybridTimestamp leaseStart) {
        var group = new ZonePartitionId(1, 0);
        var inflights = inflights(group, leaseStart);
        UUID tx = UUID.randomUUID();
        inflights.addInflight(tx);
        return inflights.lockTxForNewUpdates(tx, Map.of(group,
                new PendingTxPartitionEnlistment("old-primary", new HybridTimestamp(980, 0).longValue(), 10)));
    }

    private static TransactionInflights inflights(ZonePartitionId group, @Nullable HybridTimestamp leaseStart) {
        var now = new HybridTimestamp(1_000, 0);
        ClockService clock = mock(ClockService.class);
        when(clock.now()).thenReturn(now);
        PlacementDriver placementDriver = mock(PlacementDriver.class);
        ReplicaMeta primary = leaseStart == null ? null : mock(ReplicaMeta.class);
        if (primary != null) {
            when(primary.getStartTime()).thenReturn(leaseStart);
        }
        when(placementDriver.getPrimaryReplica(group, now)).thenReturn(CompletableFuture.completedFuture(primary));
        return new TransactionInflights(placementDriver, clock);
    }

    @Test
    void firstFailureSurvivesFinishingAndCleanupMetadataUpdates() {
        IllegalStateException reason = new IllegalStateException("original");
        TxStateMeta initial = TxStateMeta.builder(TxState.PENDING).lastException(reason).build();
        TxStateMeta finished = initial.finishing(false).mutate().txState(TxState.ABORTED)
                .lastException(new IllegalArgumentException("secondary")).cleanupCompletionTimestamp(10L).build();
        assertSame(reason, finished.lastException());
    }
}
