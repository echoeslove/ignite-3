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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.ignite.internal.hlc.HybridTimestampTracker;
import org.apache.ignite.internal.tx.TransactionKilledException;
import org.apache.ignite.internal.tx.TxManager;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.junit.jupiter.api.Test;

class KilledTransactionCleanupFutureTest {
    @Test
    void repeatedKillAndRollbackCannotFinishBeforeActualAbort() {
        UUID id = UUID.randomUUID();
        TxManager manager = mock(TxManager.class);
        AtomicReference<TxStateMeta> metadata = new AtomicReference<>(TxStateMeta.builder(TxState.PENDING).build());
        when(manager.stateMeta(id)).thenAnswer(invocation -> metadata.get());
        when(manager.updateTxMeta(any(), any())).thenAnswer(invocation -> {
            Function<TxStateMeta, TxStateMeta> update = invocation.getArgument(1);
            metadata.set(update.apply(metadata.get()));
            return metadata.get();
        });
        CompletableFuture<Void> abort = new CompletableFuture<>();
        when(manager.finish(any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), any(), any())).thenReturn(abort);
        ReadWriteTransactionImpl tx = new ReadWriteTransactionImpl(
                manager, HybridTimestampTracker.emptyTracker(), id, UUID.randomUUID(), false, 10000, false);
        CompletableFuture<Void> kill = tx.kill();
        assertSame(kill, tx.kill());
        CompletableFuture<Void> rollback = tx.rollbackAsync();
        assertFalse(kill.isDone());
        assertFalse(rollback.isDone());
        abort.complete(null);
        kill.join();
        rollback.join();
        tx.rollbackAsync().join();
        assertThrows(CompletionException.class, () -> tx.commitAsync().join());
        assertThrows(CompletionException.class, () -> tx.commitAsync().join());
        org.junit.jupiter.api.Assertions.assertTrue(tx.failureReason() instanceof TransactionKilledException);
    }

    @Test
    void embeddedTransactionClosureRestartsAfterSuccessfulKillCleanup() {
        TxManager manager = mock(TxManager.class);
        when(manager.finish(any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        org.apache.ignite.tx.IgniteTransactions transactions = new org.apache.ignite.tx.IgniteTransactions() {
            @Override
            public org.apache.ignite.tx.Transaction begin(org.apache.ignite.tx.TransactionOptions options) {
                return new ReadWriteTransactionImpl(manager, HybridTimestampTracker.emptyTracker(),
                        UUID.randomUUID(), UUID.randomUUID(), false, 1000, false);
            }

            @Override
            public CompletableFuture<org.apache.ignite.tx.Transaction> beginAsync(
                    org.apache.ignite.tx.TransactionOptions options
            ) {
                return CompletableFuture.completedFuture(begin(options));
            }
        };
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        String value = transactions.runInTransaction(tx -> {
            if (attempts.incrementAndGet() == 1) {
                ReadWriteTransactionImpl first = (ReadWriteTransactionImpl) tx;
                first.kill().join();
                throw new TransactionKilledException(first.id());
            }
            return "committed";
        }, new org.apache.ignite.tx.TransactionOptions().timeoutMillis(1000));
        org.junit.jupiter.api.Assertions.assertEquals("committed", value);
        org.junit.jupiter.api.Assertions.assertEquals(2, attempts.get());
    }
}
