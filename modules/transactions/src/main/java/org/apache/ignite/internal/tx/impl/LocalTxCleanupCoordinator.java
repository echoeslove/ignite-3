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

import static org.apache.ignite.internal.tx.TxState.ABORTED;
import static org.apache.ignite.internal.tx.TxState.COMMITTED;
import static org.apache.ignite.internal.tx.TxState.isFinalState;
import static org.apache.ignite.internal.util.CompletableFutures.allOf;
import static org.apache.ignite.lang.ErrorGroups.Transactions.TX_ALREADY_FINISHED_ERR;

import java.util.ArrayList;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.internal.lang.NodeStoppingException;
import org.apache.ignite.internal.logger.IgniteLogger;
import org.apache.ignite.internal.logger.Loggers;
import org.apache.ignite.internal.tx.LocalTxCleanup;
import org.apache.ignite.internal.tx.LockManager;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.apache.ignite.internal.util.IgniteSpinBusyLock;
import org.apache.ignite.tx.TransactionException;

/**
 * Repairs local resources omitted by distributed recovery. Driven only by the existing vacuum cycle.
 * Registration and the vacuum admission check are serialized by the volatile transaction metadata map.
 */
class LocalTxCleanupCoordinator {
    private static final IgniteLogger LOG = Loggers.forClass(LocalTxCleanupCoordinator.class);
    private final Set<UUID> waiterChecks = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<UUID, Set<LocalTxCleanup>> resources = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, CompletableFuture<Void>> cleanups = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Integer> receivedCleanups = new ConcurrentHashMap<>();
    private final Semaphore capacity = new Semaphore(64);
    private final IgniteSpinBusyLock busyLock = new IgniteSpinBusyLock();
    private final LockManager lockManager;
    private final Executor executor;
    private final Function<UUID, TxStateMeta> metadata;
    private final BiFunction<UUID, TxStateMeta, CompletableFuture<Void>> release;

    LocalTxCleanupCoordinator(
            LockManager lockManager,
            Executor executor,
            Function<UUID, TxStateMeta> metadata,
            BiFunction<UUID, TxStateMeta, CompletableFuture<Void>> release
    ) {
        this.lockManager = lockManager;
        this.executor = executor;
        this.metadata = metadata;
        this.release = release;
    }

    void register(UUID txId, LocalTxCleanup participant) {
        if (!busyLock.enterBusy()) {
            throw new IllegalStateException("Transaction manager is stopping");
        }
        try {
            resources.compute(txId, (id, entries) -> {
                if (entries == null) {
                    entries = ConcurrentHashMap.newKeySet();
                }
                entries.add(participant);
                return entries;
            });
        } finally {
            busyLock.leaveBusy();
        }
    }

    void unregister(UUID txId, LocalTxCleanup participant) {
        resources.computeIfPresent(txId, (id, entries) -> {
            entries.remove(participant);
            return entries.isEmpty() ? null : entries;
        });
    }

    boolean hasResources(UUID txId) {
        return resources.containsKey(txId) || cleanups.containsKey(txId)
                || receivedCleanups.containsKey(txId) || lockManager.hasLockResources(txId);
    }

    void cleanupStarted(UUID txId) {
        if (busyLock.enterBusy()) {
            try {
                receivedCleanups.merge(txId, 1, Integer::sum);
            } finally {
                busyLock.leaveBusy();
            }
        }
    }

    void cleanupFinished(UUID txId) {
        receivedCleanups.computeIfPresent(txId, (id, count) -> count == 1 ? null : count - 1);
    }

    /** Schedules at most one task per transaction. Capacity exhaustion leaves metadata pinned until a later vacuum cycle. */
    void cleanup(UUID txId, TxStateMeta state) {
        if (!busyLock.enterBusy()) {
            return;
        }
        try {
            CompletableFuture<Void> existing = cleanups.get(txId);
            if (existing != null) {
                wakeLateAbortWaiters(txId, state, existing);
                return;
            }
            if (!capacity.tryAcquire()) {
                return;
            }
            CompletableFuture<Void> result = new CompletableFuture<>();
            if (cleanups.putIfAbsent(txId, result) != null) {
                capacity.release();
                return;
            }
            result.whenComplete((unused, error) -> {
                cleanups.remove(txId, result);
                capacity.release();
            });
            try {
                executor.execute(() -> runCleanup(txId, state, result));
            } catch (Throwable error) {
                result.completeExceptionally(error);
            }
        } finally {
            busyLock.leaveBusy();
        }
    }

    /** Admitted operations can reach another lock after the first waiter pass. Revisit without attaching another barrier. */
    private void wakeLateAbortWaiters(UUID txId, TxStateMeta state, CompletableFuture<Void> owner) {
        if (state.txState() != ABORTED || !waiterChecks.add(txId)) {
            return;
        }
        try {
            executor.execute(() -> {
                try {
                    if (busyLock.enterBusy()) {
                        try {
                            if (cleanups.get(txId) == owner) {
                                lockManager.failAllWaiters(txId, new TransactionException(
                                        TX_ALREADY_FINISHED_ERR, "Transaction is aborted [txId=" + txId + ']'));
                            }
                        } finally {
                            busyLock.leaveBusy();
                        }
                    }
                } catch (Throwable error) {
                    LOG.warn("Failed to end aborted transaction waiters [txId={}]", error, txId);
                } finally {
                    waiterChecks.remove(txId);
                }
            });
        } catch (Throwable error) {
            waiterChecks.remove(txId);
            LOG.warn("Failed to schedule aborted transaction waiter cleanup [txId={}]", error, txId);
        }
    }

    private void runCleanup(UUID txId, TxStateMeta expected, CompletableFuture<Void> result) {
        if (!busyLock.enterBusy()) {
            result.completeExceptionally(new NodeStoppingException());
            return;
        }
        try {
            TxStateMeta state = metadata.apply(txId);
            // Normal cleanup may have completed and vacuumed the state before this queued repair started.
            if (state == null && !resources.containsKey(txId) && !lockManager.hasLockResources(txId)) {
                result.complete(null);
                return;
            }
            if (state == null || !isFinalState(state.txState()) || state.txState() != expected.txState()
                    || (state.txState() == COMMITTED && state.commitTimestamp() == null)) {
                throw new IllegalStateException("Reliable final transaction state is required for local cleanup: " + txId);
            }
            Set<LocalTxCleanup> participants = resources.get(txId);
            ArrayList<CompletableFuture<?>> barriers = new ArrayList<>();
            if (participants != null) {
                for (LocalTxCleanup participant : participants) {
                    try {
                        barriers.add(participant.cleanup(txId, state));
                    } catch (Throwable error) {
                        barriers.add(CompletableFuture.failedFuture(error));
                    }
                }
            }
            allOf(barriers).thenCompose(unused -> releaseAfterDrain(txId, state))
                    .whenComplete((unused, error) -> {
                        if (error == null) {
                            result.complete(null);
                        } else {
                            result.completeExceptionally(error);
                        }
                    });
        } catch (Throwable error) {
            result.completeExceptionally(error);
        } finally {
            busyLock.leaveBusy();
        }
    }

    private CompletableFuture<Void> releaseAfterDrain(UUID txId, TxStateMeta state) {
        if (!busyLock.enterBusy()) {
            return CompletableFuture.failedFuture(new NodeStoppingException());
        }
        try {
            return release.apply(txId, state);
        } finally {
            busyLock.leaveBusy();
        }
    }

    void stop() {
        busyLock.block();
        cleanups.values().forEach(future -> future.completeExceptionally(new NodeStoppingException()));
        cleanups.clear();
        resources.clear();
        receivedCleanups.clear();
        waiterChecks.clear();
    }
}
