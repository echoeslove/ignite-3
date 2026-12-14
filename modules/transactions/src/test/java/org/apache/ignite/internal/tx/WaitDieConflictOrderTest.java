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

import static org.apache.ignite.internal.testframework.matchers.CompletableFutureExceptionMatcher.willThrow;
import static org.apache.ignite.internal.testframework.matchers.CompletableFutureMatcher.willSucceedFast;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.UUID;
import org.apache.ignite.internal.tx.impl.DeadlockPreventionPolicyImpl;
import org.apache.ignite.internal.tx.impl.DeadlockPreventionPolicyImpl.TxIdComparators;
import org.apache.ignite.internal.tx.impl.HeapLockManager;
import org.apache.ignite.internal.tx.test.TestTransactionIds;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Conflicting lower-priority owners must not hide an owner that forbids waiting. */
class WaitDieConflictOrderTest {
    @ParameterizedTest
    @CsvSource({"NATURAL,true", "NATURAL,false", "REVERSED,true", "REVERSED,false"})
    void rejectsConflictWithHigherPriorityOwner(TxIdComparators comparator, boolean upgrade) {
        var policy = new DeadlockPreventionPolicyImpl(comparator, 0);
        var manager = HeapLockManager.smallInstance();
        manager.start(policy);

        UUID[] transactions = {TestTransactionIds.newTransactionId(), TestTransactionIds.newTransactionId(),
                TestTransactionIds.newTransactionId()};
        Arrays.sort(transactions, policy.txIdComparator());
        UUID a = transactions[0];
        UUID b = transactions[1];
        UUID c = transactions[2];
        var key1 = new LockKey(22, "shared-index-key");
        var key2 = new LockKey(22, "other-key");

        try {
            assertThat(manager.acquire(a, key1, LockMode.S), willSucceedFast());
            if (upgrade) {
                assertThat(manager.acquire(b, key1, LockMode.S), willSucceedFast());
            }
            assertThat(manager.acquire(b, key2, LockMode.X), willSucceedFast());
            assertThat(manager.acquire(c, key1, LockMode.S), willSucceedFast());

            var blockedA = manager.acquire(a, key2, LockMode.X);
            assertFalse(blockedA.isDone());

            var rejectedB = manager.acquire(b, key1, LockMode.X);
            assertTrue(rejectedB.isDone(), "B must fail despite the lower-priority C owner");
            assertThat(rejectedB, willThrow(LockException.class));
            if (upgrade) {
                assertEquals(LockMode.S, manager.waiter(key1, b).lockMode());
            }
            assertFalse(blockedA.isDone(), "Rejecting an operation must not release B's existing locks");

            manager.releaseAll(b);
            assertThat(blockedA, willSucceedFast());
            assertEquals(LockMode.S, manager.waiter(key1, c).lockMode());
        } finally {
            for (UUID tx : transactions) {
                manager.releaseAll(tx);
            }
        }

        assertTrue(manager.isEmpty());
    }

    @Test
    void rejectsExistingWaiterWhenHigherPriorityOwnerArrivesLater() {
        var manager = HeapLockManager.smallInstance();
        manager.start(new DeadlockPreventionPolicyImpl(TxIdComparators.NATURAL, 0));
        UUID a = TestTransactionIds.newTransactionId();
        UUID b = TestTransactionIds.newTransactionId();
        UUID c = TestTransactionIds.newTransactionId();
        UUID d = TestTransactionIds.newTransactionId();
        var key1 = new LockKey(22, "late-owner-key");
        var key2 = new LockKey(22, "held-by-waiter");

        try {
            assertThat(manager.acquire(c, key1, LockMode.S), willSucceedFast());
            assertThat(manager.acquire(d, key1, LockMode.S), willSucceedFast());
            assertThat(manager.acquire(b, key2, LockMode.X), willSucceedFast());
            var blockedB = manager.acquire(b, key1, LockMode.X);
            assertFalse(blockedB.isDone());

            assertThat(manager.acquire(a, key1, LockMode.S), willSucceedFast());
            var blockedA = manager.acquire(a, key2, LockMode.X);
            assertFalse(blockedA.isDone());

            // Rechecking B must see A even though another lower-priority owner D still holds S.
            manager.releaseAll(c);
            assertTrue(blockedB.isDone());
            assertThat(blockedB, willThrow(LockException.class));
            assertFalse(blockedA.isDone());
            manager.releaseAll(b);
            assertThat(blockedA, willSucceedFast());
        } finally {
            for (UUID tx : new UUID[]{a, b, c, d}) {
                manager.releaseAll(tx);
            }
        }

        assertTrue(manager.isEmpty());
    }

    @Test
    void usesPriorityRatherThanOnlyTransactionAge() {
        var manager = HeapLockManager.smallInstance();
        manager.start(new DeadlockPreventionPolicyImpl(TxIdComparators.NATURAL, 0));
        UUID requester = TestTransactionIds.newTransactionId(TxPriority.LOW);
        UUID lowerPriorityOwner = TestTransactionIds.newTransactionId(TxPriority.LOW);
        UUID higherPriorityOwner = TestTransactionIds.newTransactionId(TxPriority.NORMAL);
        var key = new LockKey(22, "priority-key");

        try {
            assertThat(manager.acquire(lowerPriorityOwner, key, LockMode.S), willSucceedFast());
            assertThat(manager.acquire(higherPriorityOwner, key, LockMode.S), willSucceedFast());
            var request = manager.acquire(requester, key, LockMode.X);
            assertTrue(request.isDone());
            assertThat(request, willThrow(LockException.class));
        } finally {
            manager.releaseAll(requester);
            manager.releaseAll(lowerPriorityOwner);
            manager.releaseAll(higherPriorityOwner);
        }

        assertTrue(manager.isEmpty());
    }
}
