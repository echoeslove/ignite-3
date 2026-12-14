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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;
import org.apache.ignite.internal.tx.impl.HeapLockManager;
import org.apache.ignite.internal.tx.impl.WoundWaitDeadlockPreventionPolicy;
import org.junit.jupiter.api.Test;

class CoarseSealRegressionTest {
    @Test
    void rejectedSharedLockMustNotLeaveOwnerOutsideTransactionResources() {
        HeapLockManager locks = HeapLockManager.smallInstance();
        locks.start(new WoundWaitDeadlockPreventionPolicy());
        UUID victim = UUID.randomUUID();
        locks.acquire(victim, new LockKey("A"), LockMode.IX).join();
        locks.failAllWaiters(victim, new Exception("sealed"));
        assertTrue(locks.acquire(victim, new LockKey("B"), LockMode.S).isCompletedExceptionally());
        locks.releaseAll(victim);
        assertFalse(locks.acquire(UUID.randomUUID(), new LockKey("B"), LockMode.IX).isCompletedExceptionally());
    }
}
