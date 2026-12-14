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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.apache.ignite.internal.tx.impl.PersistentTxStateVacuumizer.PersistentTxStateVacuumResult;
import org.apache.ignite.internal.tx.metrics.ResourceVacuumMetrics;
import org.junit.jupiter.api.Test;

class LocalTxVacuumGateTest {
    private final VolatileTxStateMetaStorage storage = new VolatileTxStateMetaStorage();
    private final ResourceVacuumMetrics metrics = mock(ResourceVacuumMetrics.class);
    private final UUID txId = UUID.randomUUID();

    private void initialize() {
        storage.start();
        storage.updateMeta(txId, old -> new TxStateMeta(
                TxState.ABORTED, null, new ZonePartitionId(1, 0), null, null, null));
    }

    @Test
    void resourcesPinMetadataEvenWithZeroTtl() {
        initialize();
        AtomicBoolean clean = new AtomicBoolean(false);
        storage.vacuum(100, 0, ids -> {
            assertTrue(ids.isEmpty());
            return completedFuture(new PersistentTxStateVacuumResult(Set.of(), 0));
        }, metrics, (id, meta) -> clean.get()).join();
        assertNotNull(storage.state(txId));
        clean.set(true);
        storage.vacuum(101, 0, ids -> {
            assertEquals(1, ids.size());
            return completedFuture(new PersistentTxStateVacuumResult(Set.of(txId), 1));
        }, metrics, (id, meta) -> clean.get()).join();
        assertNull(storage.state(txId));
    }

    @Test
    void resourcesAreRecheckedBeforeFinalRemoval() {
        initialize();
        AtomicBoolean clean = new AtomicBoolean(true);
        CompletableFuture<PersistentTxStateVacuumResult> persistent = new CompletableFuture<>();
        CompletableFuture<Void> vacuum = storage.vacuum(100, 0, ids -> persistent, metrics, (id, meta) -> clean.get());
        clean.set(false);
        persistent.complete(new PersistentTxStateVacuumResult(Set.of(txId), 1));
        vacuum.join();
        assertNotNull(storage.state(txId));
    }

    @Test
    void changedCleanupTimestampStillPreventsStaleDeletion() {
        initialize();
        CompletableFuture<PersistentTxStateVacuumResult> persistent = new CompletableFuture<>();
        CompletableFuture<Void> vacuum = storage.vacuum(100, 0, ids -> persistent, metrics, (id, meta) -> true);
        storage.updateMeta(txId, old -> old.mutate().cleanupCompletionTimestamp(200L).build());
        persistent.complete(new PersistentTxStateVacuumResult(Set.of(txId), 1));
        vacuum.join();
        assertNotNull(storage.state(txId));
        assertEquals(200L, storage.state(txId).cleanupCompletionTimestamp());
    }
}
