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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.partitiondistribution.Assignment;
import org.apache.ignite.internal.partitiondistribution.TokenizedAssignments;
import org.apache.ignite.internal.placementdriver.leases.Lease;
import org.apache.ignite.internal.replicator.ReplicationGroupId;

/** One on-demand pass over existing leases; it never grants leases or changes assignments. */
final class LeaseBalancer {
    private LeaseBalancer() {
    }

    static Map<ReplicationGroupId, String> plan(
            Map<ReplicationGroupId, Lease> leases,
            Map<ReplicationGroupId, TokenizedAssignments> stable,
            Set<ReplicationGroupId> changingGroups,
            Function<String, InternalClusterNode> nodeLookup,
            HybridTimestamp now
    ) {
        Map<String, Integer> counts = new HashMap<>();
        List<Lease> candidates = new ArrayList<>();
        for (Lease lease : leases.values()) {
            if (!lease.isAccepted() || lease.getLeaseholder() == null || lease.getExpirationTime().compareTo(now) <= 0) {
                continue;
            }
            counts.merge(lease.getLeaseholder(), 1, Integer::sum);
            candidates.add(lease);
        }
        candidates.sort(Comparator.<Lease>comparingInt(lease -> -counts.get(lease.getLeaseholder()))
                .thenComparing(lease -> lease.replicationGroupId().toString()));
        Map<ReplicationGroupId, String> moves = new HashMap<>();
        for (Lease lease : candidates) {
            ReplicationGroupId group = lease.replicationGroupId();
            TokenizedAssignments assignments = stable.get(group);
            if (!lease.isProlongable() || changingGroups.contains(group) || assignments == null) {
                continue;
            }
            String source = lease.getLeaseholder();
            String target = null;
            for (Assignment assignment : assignments.nodes()) {
                String name = assignment.consistentId();
                if (!assignment.isPeer() || source.equals(name) || nodeLookup.apply(name) == null) {
                    continue;
                }
                if (target == null || counts.getOrDefault(name, 0) < counts.getOrDefault(target, 0)
                        || (counts.getOrDefault(name, 0).equals(counts.getOrDefault(target, 0)) && name.compareTo(target) < 0)) {
                    target = name;
                }
            }
            if (target != null && counts.get(source) > counts.getOrDefault(target, 0) + 1) {
                moves.put(group, target);
                counts.merge(source, -1, Integer::sum);
                counts.merge(target, 1, Integer::sum);
            }
        }
        return moves;
    }
}
