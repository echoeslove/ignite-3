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

package org.apache.ignite.internal.table.distributed.replicator;

import static java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater;
import static org.apache.ignite.internal.util.CompletableFutures.nullCompletedFuture;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import org.apache.ignite.internal.partition.replicator.network.replication.RequestType;
import org.apache.ignite.internal.tx.LocalTxCleanup;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.jetbrains.annotations.Nullable;

/**
 * The class is responsible to track partition enlistment operations in a thread safe way.
 * Its main purpose is to ensure absence of data races in case of concurrent transaction rollback and partition enlistment operation.
 *
 * <p>Partition operations register itself using {@link #addInflight(UUID, Predicate, RequestType)} method.
 *
 * <p>Before transaction cleanup {@link #lockForCleanup(UUID)} is called, which prevents enlistment of new operations and ensures all
 * current operations are completed.
 */
public class PartitionInflights {
    /** Hint for maximum concurrent txns. */
    private static final int MAX_CONCURRENT_TXNS_HINT = 1024;

    /** Field updater for inflights. */
    private static final AtomicLongFieldUpdater<CleanupContext> INFLIGHTS_UPDATER = newUpdater(CleanupContext.class, "inflights");

    /** Txn contexts. */
    private final ConcurrentHashMap<UUID, CleanupContext> txCtxMap = new ConcurrentHashMap<>(MAX_CONCURRENT_TXNS_HINT);

    /** Participant callback for cleanup of resources on a former primary. */
    private final ParticipantCleanup localCleanup;

    PartitionInflights(ParticipantCleanup localCleanup) {
        this.localCleanup = localCleanup;
    }

    /** Admit an operation and publish the first local participant before metadata can be vacuumed. */
    @Nullable CleanupContext addInflight(UUID txId, Predicate<CleanupContext> admit, RequestType requestType) {
        var accepted = new AtomicReference<CleanupContext>();
        txCtxMap.compute(txId, (uuid, prior) -> {
            CleanupContext ctx = prior == null ? new CleanupContext(localCleanup) : prior;
            if (ctx.finishFut != null || !admit.test(ctx)) {
                return prior;
            }
            INFLIGHTS_UPDATER.incrementAndGet(ctx);
            if (requestType.isRwRead()) {
                ctx.hasReads = true;
            } else {
                ctx.hasWrites = true;
            }
            accepted.set(ctx);
            return ctx;
        });
        return accepted.get();
    }

    /**
     * Unregisters the inflight for a transaction.
     *
     * @param ctx Cleanup context.
     */
    static void removeInflight(CleanupContext ctx) {
        long val = INFLIGHTS_UPDATER.decrementAndGet(ctx);

        if (ctx.finishFut != null && val == 0) {
            // If finishFut is null, counter can only go down.
            ctx.finishFut.complete(null);
        }
    }

    /**
     * Locks a transaction for cleanup. This prevents new enlistments into the transaction.
     *
     * @param txId Transaction id.
     * @return The context.
     */
    @Nullable CleanupContext lockForCleanup(UUID txId) {
        return txCtxMap.compute(txId, (uuid, ctx) -> {
            if (ctx == null) {
                return null;
            }

            if (ctx.finishFut == null) {
                ctx.finishFut = INFLIGHTS_UPDATER.get(ctx) == 0 ? nullCompletedFuture() : new CompletableFuture<>();

                // Avoiding a data race with a concurrent decrementing thread, which might not see finishFut publication.
                if (INFLIGHTS_UPDATER.get(ctx) == 0 && !ctx.finishFut.isDone()) {
                    ctx.finishFut = nullCompletedFuture();
                }
            }

            return ctx;
        });
    }

    /**
     * Cleanup inflights context for this transaction.
     *
     * @param uuid Tx id.
     */
    boolean erase(UUID uuid, CleanupContext expected) {
        return txCtxMap.remove(uuid, expected);
    }

    /**
     * Check if the inflights map contains a given transaction.
     *
     * @param txId Tx id.
     * @return {@code True} if contains.
     */
    public boolean contains(UUID txId) {
        return txCtxMap.containsKey(txId);
    }

    /**
     * Shared cleanup context.
     */
    public static class CleanupContext implements LocalTxCleanup {
        private final ParticipantCleanup localCleanup;
        /** Registration is protected by the partition admission lock. */
        boolean registered;

        /** Whether the transaction admitted a read on this partition. */
        boolean hasReads;

        CleanupContext(ParticipantCleanup localCleanup) {
            this.localCleanup = localCleanup;
        }

        @Override
        public CompletableFuture<Void> cleanup(UUID txId, TxStateMeta state) {
            return localCleanup.cleanup(txId, state, this);
        }

        /** An enlistment guard. Not null value means enlistments are not allowed any more. */
        volatile CompletableFuture<Void> finishFut;
        /** Inflights counter. */
        volatile long inflights = 0;
        /** Flag to test if a transaction has writes. If no writes, cleanup message will be skipped. */
        volatile boolean hasWrites = false;
    }

    @Nullable CleanupContext get(UUID txId) {
        return txCtxMap.get(txId);
    }

    void forEach(BiConsumer<UUID, CleanupContext> action) {
        txCtxMap.forEach(action);
    }

    @FunctionalInterface
    interface ParticipantCleanup {
        CompletableFuture<Void> cleanup(UUID txId, TxStateMeta finalState, CleanupContext context);
    }
}
