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

package org.apache.ignite.internal.placementdriver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.partitiondistribution.Assignment;
import org.apache.ignite.internal.partitiondistribution.TokenizedAssignments;
import org.apache.ignite.internal.placementdriver.leases.Lease;
import org.apache.ignite.internal.replicator.ReplicationGroupId;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.junit.jupiter.api.Test;

class LeaseBalancerTest {
    private final Map<ReplicationGroupId, Lease> leases = new HashMap<>();

    private final Map<ReplicationGroupId, TokenizedAssignments> stable = new HashMap<>();

    private final HybridTimestamp now = new HybridTimestamp(1000, 0);

    private void add(int partition, String holder, Set<Assignment> assignments) {
        ZonePartitionId group = new ZonePartitionId(1, partition);
        leases.put(group, new Lease(holder, UUID.randomUUID(), new HybridTimestamp(100, 0),
                new HybridTimestamp(5000, 0), true, true, null, group));
        TokenizedAssignments tokenized = mock(TokenizedAssignments.class);
        when(tokenized.nodes()).thenReturn(assignments);
        stable.put(group, tokenized);
    }

    @Test
    void balancesOnePassWithoutChangingLeaseIntervals() {
        Set<Assignment> voters = Set.of(Assignment.forPeer("a"), Assignment.forPeer("b"), Assignment.forPeer("c"));
        for (int i = 0; i < 12; i++) {
            add(i, "a", voters);
        }
        Map<ReplicationGroupId, String> moves = LeaseBalancer.plan(leases, stable, Set.of(),
                name -> mock(InternalClusterNode.class), now);
        assertEquals(8, moves.size());
        assertEquals(4, moves.values().stream().filter("b"::equals).count());
        assertEquals(4, moves.values().stream().filter("c"::equals).count());
        assertTrue(leases.values().stream().allMatch(Lease::isProlongable));
    }

    @Test
    void neverMovesToLearnerOrMissingNode() {
        for (int i = 0; i < 6; i++) {
            add(i, "a", Set.of(Assignment.forPeer("a"), Assignment.forLearner("b"), Assignment.forPeer("c")));
        }
        assertTrue(LeaseBalancer.plan(leases, stable, Set.of(), name -> null, now).isEmpty());
        assertTrue(LeaseBalancer.plan(leases, stable, Set.of(),
                name -> "b".equals(name) ? mock(InternalClusterNode.class) : null, now).isEmpty());
    }

    @Test
    void skipsGroupsWithChangingAssignments() {
        for (int i = 0; i < 6; i++) {
            add(i, "a", Set.of(Assignment.forPeer("a"), Assignment.forPeer("b")));
        }
        assertTrue(LeaseBalancer.plan(leases, stable, Set.copyOf(stable.keySet()),
                name -> mock(InternalClusterNode.class), now).isEmpty());
    }

    @Test
    void balancedDistributionNeedsNoCas() {
        for (int i = 0; i < 9; i++) {
            add(i, "abc".substring(i % 3, i % 3 + 1),
                    Set.of(Assignment.forPeer("a"), Assignment.forPeer("b"), Assignment.forPeer("c")));
        }
        assertTrue(LeaseBalancer.plan(leases, stable, Set.of(), name -> mock(InternalClusterNode.class), now).isEmpty());
    }
}
