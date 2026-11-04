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

package org.apache.ignite.internal.raft.client;

import static org.apache.ignite.internal.testframework.IgniteTestUtils.waitForCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.ignite.internal.raft.Peer;
import org.apache.ignite.internal.testframework.BaseIgniteAbstractTest;
import org.apache.ignite.raft.jraft.util.Utils;
import org.junit.jupiter.api.Test;

/** Regression tests for private caller deadlines against unbounded leader state. */
class RaftCommandExecutorDeadlineTest extends BaseIgniteAbstractTest {
    @Test
    void shortDeadlineDoesNotCompleteOtherWaiters() throws Exception {
        LeaderAvailabilityState state = new LeaderAvailabilityState();
        CompletableFuture<Long> unbounded = state.awaitLeader();
        CompletableFuture<Long> longer = deadline(state.awaitLeader(), Utils.monotonicMsAfter(5_000));
        CompletableFuture<Long> shorter = deadline(state.awaitLeader(), Utils.monotonicMsAfter(50));

        ExecutionException error = assertThrows(ExecutionException.class, () -> shorter.get(5, TimeUnit.SECONDS));
        assertInstanceOf(TimeoutException.class, error.getCause());
        assertFalse(unbounded.isDone());
        assertFalse(longer.isDone());

        state.updateKnownLeaderAndTerm(new Peer("leader"), 2L);

        assertEquals(2L, longer.get(5, TimeUnit.SECONDS));
        assertEquals(2L, unbounded.join());
    }

    @Test
    void expiredDeadlineRemovesRegistration() throws Exception {
        LeaderAvailabilityState state = new LeaderAvailabilityState();
        CompletableFuture<Long> unbounded = state.awaitLeader();
        CompletableFuture<Long> expired = deadline(unbounded, Utils.monotonicMs() - 1);

        assertThrows(ExecutionException.class, () -> expired.get(5, TimeUnit.SECONDS));
        assertEquals(0, pending(state));
    }

    @Test
    void infiniteDeadlineRetainsCallerRegistration() throws Exception {
        LeaderAvailabilityState state = new LeaderAvailabilityState();
        CompletableFuture<Long> unbounded = state.awaitLeader();
        CompletableFuture<Long> infinite = deadline(unbounded, Long.MAX_VALUE);

        assertSame(unbounded, infinite);
        unbounded.complete(3L);
        assertEquals(3L, infinite.join());
    }

    @Test
    void expiredCallersAreRemovedWhileLeaderRemainsUnavailable() throws Exception {
        LeaderAvailabilityState state = new LeaderAvailabilityState();
        CompletableFuture<Long> live = state.awaitLeader();
        CompletableFuture<?>[] expired = new CompletableFuture<?>[1000];
        for (int i = 0; i < expired.length; i++) {
            expired[i] = deadline(state.awaitLeader(), Utils.monotonicMsAfter(20));
        }
        CompletableFuture.allOf(expired).handle((value, error) -> null).get(5, TimeUnit.SECONDS);
        assertTrue(waitForCondition(() -> pending(state) == 1, 1000));
        assertFalse(live.isDone());
        state.stop(new IllegalStateException("stopping"));
        assertEquals(0, pending(state));
        assertThrows(ExecutionException.class, () -> live.get(1, TimeUnit.SECONDS));
    }

    private static int pending(LeaderAvailabilityState state) {
        try {
            Field field = LeaderAvailabilityState.class.getDeclaredField("waiters");
            field.setAccessible(true);
            Field lock = LeaderAvailabilityState.class.getDeclaredField("mutex");
            lock.setAccessible(true);
            synchronized (lock.get(state)) {
                return ((Set<?>) field.get(state)).size();
            }
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> CompletableFuture<T> deadline(CompletableFuture<T> future, long deadline) throws Exception {
        Method method = RaftCommandExecutor.class.getDeclaredMethod("applyDeadline", CompletableFuture.class, long.class);
        method.setAccessible(true);
        return (CompletableFuture<T>) method.invoke(null, future, deadline);
    }
}
