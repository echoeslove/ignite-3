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

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.tx.LocalTxCleanup;
import org.apache.ignite.internal.tx.LockManager;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.junit.jupiter.api.Test;

class LocalTxCleanupCoordinatorTest {
    private final UUID txId = UUID.randomUUID();
    private final LockManager locks = mock(LockManager.class);
    private final Map<UUID, TxStateMeta> metadata = new HashMap<>();
    private final Queue<Runnable> queue = new ArrayDeque<>();
    private final AtomicInteger releases = new AtomicInteger();
    private final AtomicBoolean held = new AtomicBoolean(true);
    private CompletableFuture<Void> releaseFuture = completedFuture(null);
    private TxStateMeta releasedState;
    private final LocalTxCleanupCoordinator coordinator = new LocalTxCleanupCoordinator(
            locks, queue::add, metadata::get, (id, state) -> {
                releases.incrementAndGet();
                releasedState = state;
                return releaseFuture.thenRun(() -> held.set(false));
            });

    private TxStateMeta state(TxState state, HybridTimestamp timestamp) {
        TxStateMeta meta = new TxStateMeta(state, null, new ZonePartitionId(1, 0), timestamp, null, null);
        metadata.put(txId, meta);
        when(locks.hasLockResources(any())).thenAnswer(invocation -> held.get());
        return meta;
    }

    @Test
    void waitsForEveryPartitionAndPreservesCommittedTimestamp() {
        HybridTimestamp timestamp = new HybridTimestamp(100, 0);
        TxStateMeta meta = state(TxState.COMMITTED, timestamp);
        CompletableFuture<Void> first = new CompletableFuture<>();
        CompletableFuture<Void> second = new CompletableFuture<>();
        LocalTxCleanup p1 = (id, outcome) -> first;
        LocalTxCleanup p2 = (id, outcome) -> second;
        coordinator.register(txId, p1);
        coordinator.register(txId, p2);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        first.complete(null);
        coordinator.unregister(txId, p1);
        assertEquals(0, releases.get());
        assertTrue(coordinator.hasResources(txId));
        coordinator.unregister(txId, p2);
        second.complete(null);
        assertEquals(1, releases.get());
        assertEquals(TxState.COMMITTED, releasedState.txState());
        assertEquals(timestamp, releasedState.commitTimestamp());
        assertFalse(coordinator.hasResources(txId));
    }

    @Test
    void failureDoesNotBypassAnotherPartitionStillInFlight() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        LocalTxCleanup broken = (id, outcome) -> {
            throw new IllegalStateException("storage");
        };
        coordinator.register(txId, broken);
        coordinator.register(txId, (id, outcome) -> pending);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        coordinator.cleanup(txId, meta);
        assertEquals(1, queue.size());
        queue.remove().run();
        assertEquals(0, releases.get());
        pending.complete(null);
        coordinator.unregister(txId, broken);
        coordinator.cleanup(txId, meta);
        assertEquals(1, queue.size());
        queue.remove().run();
        assertEquals(1, releases.get());
    }

    @Test
    void releaseFailureRetainsResourcesAndRetriesOnNextCycle() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        releaseFuture = new CompletableFuture<>();
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        for (int i = 0; i < 100; i++) {
            coordinator.cleanup(txId, meta);
        }
        assertEquals(1, queue.size());
        queue.remove().run();
        assertEquals(1, releases.get());
        releaseFuture.completeExceptionally(new IllegalStateException("temporary"));
        assertTrue(coordinator.hasResources(txId));
        releaseFuture = completedFuture(null);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        assertEquals(2, releases.get());
        assertFalse(coordinator.hasResources(txId));
    }

    @Test
    void lateAbortWaiterIsRevisitedWithoutAnotherCleanupFuture() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        CompletableFuture<Void> admittedOperation = new CompletableFuture<>();
        AtomicInteger invocations = new AtomicInteger();
        coordinator.register(txId, (id, outcome) -> {
            invocations.incrementAndGet();
            return admittedOperation;
        });
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        org.mockito.Mockito.doAnswer(invocation -> {
            admittedOperation.complete(null);
            return null;
        }).when(locks).failAllWaiters(org.mockito.ArgumentMatchers.eq(txId), any());
        for (int i = 0; i < 100; i++) {
            coordinator.cleanup(txId, meta);
        }
        assertEquals(1, queue.size());
        queue.remove().run();
        assertEquals(1, invocations.get());
        assertEquals(1, releases.get());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void retiredPartitionWaitersStillRequireLockResourceCleanup(boolean coarse) {
        HeapLockManager realLocks = new HeapLockManager(32);
        realLocks.start(new WaitDieDeadlockPreventionPolicy());
        UUID waiting = org.apache.ignite.internal.tx.test.TestTransactionIds.newTransactionId();
        UUID owner = org.apache.ignite.internal.tx.test.TestTransactionIds.newTransactionId();
        org.apache.ignite.internal.tx.LockKey key = new org.apache.ignite.internal.tx.LockKey(coarse ? null : 1, "key");
        realLocks.acquire(owner, key, coarse ? org.apache.ignite.internal.tx.LockMode.IX
                : org.apache.ignite.internal.tx.LockMode.X).join();
        CompletableFuture<?> waiter = realLocks.acquire(waiting, key, coarse ? org.apache.ignite.internal.tx.LockMode.S
                : org.apache.ignite.internal.tx.LockMode.X);
        assertFalse(waiter.isDone());
        realLocks.failAllWaiters(waiting, new IllegalStateException("aborted"));
        assertTrue(waiter.isCompletedExceptionally());
        TxStateMeta meta = new TxStateMeta(TxState.ABORTED, null, new ZonePartitionId(1, 0), null, null, null);
        LocalTxCleanupCoordinator service = new LocalTxCleanupCoordinator(realLocks, Runnable::run, id -> meta, (id, outcome) -> {
            realLocks.releaseAll(id);
            return completedFuture(null);
        });
        // Partition shutdown has already drained the failed operation and detached its participant.
        assertTrue(service.hasResources(waiting));
        service.cleanup(waiting, meta);
        assertFalse(service.hasResources(waiting));
        assertTrue(realLocks.hasLockResources(owner));
        realLocks.releaseAll(owner);
    }

    @Test
    void ordinaryCleanupKeepsMetadataPinnedUntilAllReceiversExit() {
        state(TxState.ABORTED, null);
        held.set(false);
        coordinator.cleanupStarted(txId);
        coordinator.cleanupStarted(txId);
        assertTrue(coordinator.hasResources(txId));
        coordinator.cleanupFinished(txId);
        assertTrue(coordinator.hasResources(txId));
        coordinator.cleanupFinished(txId);
        assertFalse(coordinator.hasResources(txId));
    }

    @Test
    void stopWhileWaitingDoesNotReleaseLocks() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        coordinator.register(txId, (id, outcome) -> pending);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        coordinator.stop();
        pending.complete(null);
        assertEquals(0, releases.get());
        coordinator.cleanup(txId, meta);
        assertTrue(queue.isEmpty());
    }

    @Test
    void stopBeforeExecutorRunsDoesNotReleaseLocks() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        coordinator.cleanup(txId, meta);
        coordinator.stop();
        queue.remove().run();
        assertEquals(0, releases.get());
    }

    @Test
    void missingOrNonFinalStateCannotBeGuessedAsAbort() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        for (TxState replacement : new TxState[]{TxState.PENDING, TxState.FINISHING}) {
            state(replacement, null);
            coordinator.cleanup(txId, meta);
            queue.remove().run();
        }
        metadata.remove(txId);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        assertEquals(0, releases.get());
        assertTrue(coordinator.hasResources(txId));
    }

    @Test
    void committedStateWithoutTimestampCannotBeCleaned() {
        TxStateMeta meta = state(TxState.COMMITTED, null);
        coordinator.cleanup(txId, meta);
        queue.remove().run();
        assertEquals(0, releases.get());
    }

    @Test
    void queuedRepairCanBecomeUnnecessaryAfterNormalCleanup() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        coordinator.cleanup(txId, meta);
        held.set(false);
        metadata.remove(txId);
        queue.remove().run();
        assertEquals(0, releases.get());
        assertFalse(coordinator.hasResources(txId));
    }

    @Test
    void capacityIsBoundedAndSaturatedCandidateCanRetry() {
        List<UUID> ids = new ArrayList<>();
        List<CompletableFuture<Void>> pending = new ArrayList<>();
        TxStateMeta meta = state(TxState.ABORTED, null);
        for (int i = 0; i < 65; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            metadata.put(id, meta);
            CompletableFuture<Void> future = new CompletableFuture<>();
            pending.add(future);
            coordinator.register(id, (unused, outcome) -> future);
            coordinator.cleanup(id, meta);
        }
        assertEquals(64, queue.size());
        while (!queue.isEmpty()) {
            queue.remove().run();
        }
        pending.get(0).complete(null);
        coordinator.cleanup(ids.get(64), meta);
        assertEquals(1, queue.size());
        coordinator.stop();
    }

    @Test
    void synchronousExecutorRejectionCanRetry() {
        TxStateMeta meta = state(TxState.ABORTED, null);
        AtomicBoolean reject = new AtomicBoolean(true);
        LocalTxCleanupCoordinator service = new LocalTxCleanupCoordinator(locks, task -> {
            if (reject.get()) {
                throw new IllegalStateException("executor rejected");
            }
            task.run();
        }, metadata::get, (id, outcome) -> {
            releases.incrementAndGet();
            held.set(false);
            return completedFuture(null);
        });
        service.cleanup(txId, meta);
        assertEquals(0, releases.get());
        reject.set(false);
        service.cleanup(txId, meta);
        assertEquals(1, releases.get());
        assertFalse(service.hasResources(txId));
    }
}
