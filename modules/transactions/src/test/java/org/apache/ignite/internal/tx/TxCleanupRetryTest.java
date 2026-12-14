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

package org.apache.ignite.internal.tx;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.network.ClusterNodeResolver;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.replicator.ReplicationGroupId;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.tx.impl.PlacementDriverHelper;
import org.apache.ignite.internal.tx.impl.TxCleanupRequestSender;
import org.apache.ignite.internal.tx.impl.TxMessageSender;
import org.apache.ignite.internal.tx.impl.VolatileTxStateMetaStorage;
import org.apache.ignite.internal.tx.message.CleanupReplicatedInfo;
import org.apache.ignite.internal.tx.message.TxMessagesFactory;
import org.apache.ignite.internal.util.retry.RetryUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Error responses must participate in the same retry protocol as transport failures. */
class TxCleanupRetryTest {
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private final TxMessageSender transport = mock(TxMessageSender.class);
    private final ClusterNodeResolver resolver = mock(ClusterNodeResolver.class);
    private final TxMessagesFactory messages = new TxMessagesFactory();
    private final UUID txId = UUID.randomUUID();
    private final HybridTimestamp timestamp = new HybridTimestamp(1000, 0);

    @AfterEach
    void stopExecutor() {
        executor.shutdownNow();
    }

    private TxCleanupRequestSender sender() {
        return new TxCleanupRequestSender(transport, mock(PlacementDriverHelper.class),
                mock(VolatileTxStateMetaStorage.class), executor, executor, resolver);
    }

    @Test
    void retriesRecoverableErrorResponse() throws Exception {
        when(resolver.getByConsistentId("holder")).thenReturn(mock(InternalClusterNode.class));
        AtomicInteger calls = new AtomicInteger();
        when(transport.cleanup(anyString(), isNull(), any(), anyBoolean(), isNull())).thenAnswer(invocation -> {
            if (calls.incrementAndGet() == 1) {
                return CompletableFuture.completedFuture(messages.txCleanupMessageErrorResponse()
                        .txId(txId).timestamp(timestamp).throwable(new TimeoutException()).build());
            }
            return CompletableFuture.completedFuture(messages.txCleanupMessageResponse().timestamp(timestamp).build());
        });
        sender().cleanup(new ZonePartitionId(20, 0), "holder", txId).get(3, TimeUnit.SECONDS);
        assertEquals(2, calls.get());
    }

    @Test
    void propagatesNonRecoverableErrorResponse() {
        when(transport.cleanup(anyString(), isNull(), any(), anyBoolean(), isNull())).thenReturn(
                CompletableFuture.completedFuture(messages.txCleanupMessageErrorResponse()
                        .txId(txId).timestamp(timestamp).throwable(new IllegalArgumentException("bad cleanup")).build()));
        assertThrows(ExecutionException.class,
                () -> sender().cleanup(new ZonePartitionId(20, 0), "holder", txId).get(3, TimeUnit.SECONDS));
    }

    @Test
    void stopsUnlockOnlyRetryWhenTargetHasLeft() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        when(transport.cleanup(anyString(), isNull(), any(), anyBoolean(), isNull())).thenAnswer(invocation -> {
            calls.incrementAndGet();
            return CompletableFuture.failedFuture(new TimeoutException());
        });
        sender().cleanup(new ZonePartitionId(20, 0), "gone", txId).get(3, TimeUnit.SECONDS);
        assertEquals(1, calls.get());
    }

    @Test
    void replicatedCleanupPreservesCommitTimestampAfterMetadataVacuum() throws Exception {
        VolatileTxStateMetaStorage storage = new VolatileTxStateMetaStorage();
        storage.start();
        TxCleanupRequestSender sender = new TxCleanupRequestSender(transport, mock(PlacementDriverHelper.class),
                storage, executor, executor, resolver);
        ZonePartitionId group = new ZonePartitionId(20, 0);
        when(transport.cleanup(anyString(), any(), any(), anyBoolean(), any())).thenReturn(
                CompletableFuture.completedFuture(messages.txCleanupMessageResponse().timestamp(timestamp).build()));
        Map<ReplicationGroupId, PartitionEnlistment> partitions = new HashMap<>();
        partitions.put(group, new PartitionEnlistment("holder", Set.of(21)));
        sender.cleanup(group, partitions, true, timestamp, txId).get(3, TimeUnit.SECONDS);

        // The callback must retain its timestamp even when the local metadata is already gone.
        Method callback = TxCleanupRequestSender.class.getDeclaredMethod("onCleanupReplicated", CleanupReplicatedInfo.class);
        callback.setAccessible(true);
        callback.invoke(sender, new CleanupReplicatedInfo(txId, List.of(group)));
        assertEquals(TxState.COMMITTED, storage.state(txId).txState());
        assertEquals(timestamp, storage.state(txId).commitTimestamp());
    }

    @Test
    void scheduledSynchronousFailureCompletesReturnedFuture() {
        CompletableFuture<Void> result = RetryUtil.scheduleRetry(() -> {
            throw new IllegalStateException("operation rejected");
        }, 1, TimeUnit.MILLISECONDS, executor);
        assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
    }
}
