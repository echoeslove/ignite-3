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

import static org.apache.ignite.internal.partition.replicator.network.replication.RequestType.RW_UPSERT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class PartitionInflightsBarrierTest {
    @Test
    void cleanupClosesAdmissionAndReentrantCompletionDoesNotMutateInsideCompute() {
        PartitionInflights tracker = new PartitionInflights((tx, state, context) -> CompletableFuture.completedFuture(null));
        UUID first = new UUID(0, 1);
        UUID colliding = new UUID(1, 0);
        PartitionInflights.CleanupContext context = tracker.addInflight(first, ignored -> true, RW_UPSERT);
        PartitionInflights.CleanupContext cleanup = tracker.lockForCleanup(first);
        assertFalse(cleanup.finishFut.isDone());
        assertNull(tracker.addInflight(first, ignored -> true, RW_UPSERT));
        cleanup.finishFut.thenRun(() -> {
            PartitionInflights.CleanupContext other = tracker.addInflight(colliding, ignored -> true, RW_UPSERT);
            PartitionInflights.removeInflight(other);
        });
        PartitionInflights.removeInflight(context);
        assertTrue(cleanup.finishFut.isDone());
        assertTrue(tracker.erase(first, context));
    }
}
