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

package org.apache.ignite.distributed;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.ignite.internal.TestDefaultProfilesNames.DEFAULT_AIPERSIST_PROFILE_NAME;
import static org.apache.ignite.internal.TestWrappers.unwrapIgniteImpl;
import static org.apache.ignite.internal.TestWrappers.unwrapTableImpl;
import static org.apache.ignite.internal.lang.IgniteSystemProperties.COLOCATION_FEATURE_FLAG;
import static org.apache.ignite.internal.sql.engine.util.SqlTestUtils.executeUpdate;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.internal.ClusterConfiguration;
import org.apache.ignite.internal.ClusterPerTestIntegrationTest;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.network.DefaultMessagingService;
import org.apache.ignite.internal.network.NetworkMessage;
import org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlyMultiRowPkReplicaRequest;
import org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlySingleRowPkReplicaRequest;
import org.apache.ignite.internal.partitiondistribution.TokenizedAssignments;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.replicator.message.ReplicaResponse;
import org.apache.ignite.internal.schema.BinaryRow;
import org.apache.ignite.internal.table.partition.HashPartition;
import org.apache.ignite.internal.testframework.WithSystemProperty;
import org.apache.ignite.table.Table;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.tx.Transaction;
import org.apache.ignite.tx.TransactionOptions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

/** Actual send-path observation and snapshot checks; does not use predicted recipients as evidence. */
@WithSystemProperty(key = COLOCATION_FEATURE_FLAG, value = "true")
class ItReadOnlyLocalReplicaNetworkTest extends ClusterPerTestIntegrationTest {
    private static final String TABLE = "RO_NETWORK_DATA";
    private static final String ZONE = "RO_NETWORK_ZONE";
    private static final int PARTITIONS = 32;
    private static final int ROWS = 256;
    private static final int READ_KEYS = 64;
    private static final int MISSING = 1_000_000;
    private static final String PAYLOAD = "x".repeat(1024);

    @Override
    protected int initialNodes() {
        return 3;
    }

    @Override
    protected int[] cmgMetastoreNodes() {
        return new int[]{0, 1, 2};
    }

    @Override
    protected void customizeConfiguration(ClusterConfiguration.Builder builder) {
        builder.basePort(14344).baseClientPort(21800).baseHttpPort(21300).baseHttpsPort(21400);
    }

    @Override
    protected String getNodeBootstrapConfigTemplate() {
        return super.getNodeBootstrapConfigTemplate().replace(
                DEFAULT_AIPERSIST_PROFILE_NAME + ".engine: aipersist",
                DEFAULT_AIPERSIST_PROFILE_NAME + ".engine: aipersist, "
                        + DEFAULT_AIPERSIST_PROFILE_NAME + ".sizeBytes: 67108864"
        );
    }

    @Test
    void localViewsReadConsistentSnapshotsWithoutRemoteRowReadsDuringWrites() throws Exception {
        createData();
        runWithWriter();
    }

    @Test
    void fiveNodesThreeReplicasRouteEachPartitionLocallyOrToPrimary() throws Exception {
        cluster.startNode(3);
        cluster.startNode(4);
        createData();
        IgniteImpl coordinator = unwrapIgniteImpl(cluster.node(0));
        Table table = coordinator.tables().table(TABLE);
        int zoneId = unwrapTableImpl(table).internalTable().zoneId();
        Map<Integer, TokenizedAssignments> assignments = new TreeMap<>();
        for (int part = 0; part < PARTITIONS; part++) {
            TokenizedAssignments peers = coordinator.placementDriver()
                    .getAssignments(new ZonePartitionId(zoneId, part), coordinator.clock().now()).get(30, SECONDS);
            assertEquals(3, peers.nodes().size());
            assignments.put(part, peers);
        }
        List<Integer> ids = IntStream.range(0, READ_KEYS).boxed().collect(Collectors.toCollection(ArrayList::new));
        ids.add(MISSING);
        Set<Integer> queriedPartitions = ids.stream().map(id -> ((HashPartition) table.partitionManager()
                .partitionAsync(Tuple.create().set("id", id)).join()).partitionId()).collect(Collectors.toSet());
        int singlePartition = ((HashPartition) table.partitionManager().partitionAsync(Tuple.create().set("id", 0)).join()).partitionId();
        int holders = 0;
        Transaction tx = coordinator.transactions().begin(new TransactionOptions().readOnly(true).timeoutMillis(30000));
        try {
            Long generation = null;
            for (int index = 0; index < 5; index++) {
                IgniteImpl node = unwrapIgniteImpl(cluster.node(index));
                long localPartitions = queriedPartitions.stream().filter(part -> assignments.get(part).nodes().stream()
                        .anyMatch(peer -> peer.isPeer() && peer.consistentId().equals(node.name()))).count();
                boolean singleLocal = assignments.get(singlePartition).nodes().stream()
                        .anyMatch(peer -> peer.isPeer() && peer.consistentId().equals(node.name()));
                holders += singleLocal ? 1 : 0;
                try (SendObserver observer = new SendObserver(node)) {
                    generation = checkAllViews(node.tables().table(TABLE), tx, generation);
                    Map<String, Long> observed = counters(List.of(observer));
                    assertEquals(singleLocal ? 4L : 0L, observed.getOrDefault("local.RO_GET", 0L));
                    assertEquals(singleLocal ? 0L : 4L, observed.getOrDefault("remote.RO_GET", 0L));
                    assertEquals(4 * localPartitions, observed.getOrDefault("local.RO_GET_ALL", 0L));
                    assertEquals(4 * (queriedPartitions.size() - localPartitions), observed.getOrDefault("remote.RO_GET_ALL", 0L));
                    log.info("RO_FIVE_NODE_ROUTE node={} localPartitions={} remotePartitions={} singleLocal={} counters={}",
                            node.name(), localPartitions, queriedPartitions.size() - localPartitions, singleLocal, observed);
                }
            }
            assertEquals(3, holders, "Three holders must read locally; two non-holders must read Primary");
            tx.commit();
        } finally {
            tx.rollback();
        }
        log.info("RO_FIVE_NODE_RESULT=PASS nodes=5 replicas=3 holders={} nonHolders={}", holders, 5 - holders);
    }

    @Test
    void restartedReplicasReadLocallyDespitePrimaryConcentration() throws Exception {
        createData();
        log.info("RO_PRIMARY_INITIAL {}", primaryCounts());
        Map<String, Integer> counts = primaryCounts();
        for (int round = 0; round < 3 && (round == 0 || counts.values().stream().noneMatch(count -> count == 0)); round++) {
            for (int index : new int[]{2, 1}) {
                String stopped = cluster.node(index).name();
                cluster.stopNode(index);
                Awaitility.await().atMost(60, SECONDS).untilAsserted(() -> assertEquals(0, primaryCounts().getOrDefault(stopped, 0)));
                log.info("RO_PRIMARY_STOPPED node={} counts={}", stopped, primaryCounts());
                cluster.startNode(index);
                awaitReplicas();
                log.info("RO_PRIMARY_RESTORED node={} counts={}", stopped, primaryCounts());
            }
            counts = primaryCounts();
        }
        assertEquals(3, counts.size());
        assertTrue(counts.values().stream().anyMatch(count -> count == 0), "Must reproduce a restored node with zero Primary: " + counts);
        assertTrue(counts.values().stream().mapToInt(Integer::intValue).max().orElseThrow() >= PARTITIONS / 2);
        log.info("RO_PRIMARY_CONCENTRATED {}", counts);
        runWithWriter();
    }

    private void runWithWriter() throws Exception {
        AtomicBoolean stop = new AtomicBoolean();
        AtomicLong batches = new AtomicLong();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<?> writer = executor.submit(() -> {
            long generation = 1;
            while (!stop.get()) {
                cluster.node(0).tables().table(TABLE).recordView().upsertAll(null, rows(++generation));
                batches.incrementAndGet();
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        });

        List<SendObserver> observers = new ArrayList<>();
        try {
            for (int i = 0; i < initialNodes(); i++) {
                observers.add(new SendObserver(unwrapIgniteImpl(cluster.node(i))));
            }
            for (int phase = 0; phase < 4; phase++) {
                Map<String, Long> before = counters(observers);
                long batchesBefore = batches.get();
                long started = System.nanoTime();
                for (int round = 0; round < 3; round++) {
                    // The original transaction/timestamp is deliberately shared for cross-replica snapshot comparison.
                    Transaction tx = cluster.node(0).transactions().begin(new TransactionOptions().readOnly(true).timeoutMillis(30000));
                    try {
                        long writesBeforeSnapshot = batches.get();
                        Long generation = null;
                        for (int node = 0; node < initialNodes(); node++) {
                            generation = checkAllViews(cluster.node(node).tables().table(TABLE), tx, generation);
                        }
                        if (round == 0) {
                            // Ensure a commit overlaps this snapshot, then recheck the same snapshot rather than sleeping after reads.
                            Awaitility.await().atMost(10, SECONDS).until(() -> batches.get() > writesBeforeSnapshot);
                            checkAllViews(cluster.node(0).tables().table(TABLE), tx, generation);
                        }
                        tx.commit();
                    } finally {
                        tx.rollback();
                    }
                }
                Map<String, Long> delta = difference(counters(observers), before);
                long remote = delta.getOrDefault("remote.RO_GET", 0L) + delta.getOrDefault("remote.RO_GET_ALL", 0L);
                long local = delta.getOrDefault("local.RO_GET", 0L) + delta.getOrDefault("local.RO_GET_ALL", 0L);
                assertTrue(batches.get() > batchesBefore, "Writer must commit while snapshots are checked");
                assertTrue(local > 0, "The actual send observer must see local requests");
                assertEquals(0, remote, "Default local reads must not fetch rows from remote Primary");
                assertEquals(0, delta.getOrDefault("remote.ROW_PAYLOAD_BYTES", 0L));
                log.info("RO_NETWORK_PHASE defaultLocal=true phase={} elapsedMillis={} batches={} primary={} counters={}",
                        phase, NANOSECONDS.toMillis(System.nanoTime() - started), batches.get() - batchesBefore, primaryCounts(), delta);
            }
        } finally {
            stop.set(true);
            try {
                writer.get(30, SECONDS);
            } finally {
                executor.shutdownNow();
                for (SendObserver observer : observers) {
                    observer.close();
                }
            }
        }
        assertTrue(batches.get() > 0);
        log.info("RO_NETWORK_RESULT=PASS nodes=3 replicas=3 partitions={} committedBatches={}", PARTITIONS, batches.get());
    }

    private void createData() {
        cluster.doInSession(0, session -> {
            executeUpdate("CREATE ZONE " + ZONE + " (PARTITIONS " + PARTITIONS + ", REPLICAS 3) STORAGE PROFILES ['"
                    + DEFAULT_AIPERSIST_PROFILE_NAME + "']", session);
            executeUpdate("CREATE TABLE " + TABLE + " (id INT PRIMARY KEY, serial BIGINT, payload VARCHAR(2048)) ZONE "
                    + ZONE + " STORAGE PROFILE '" + DEFAULT_AIPERSIST_PROFILE_NAME + "'", session);
        });
        awaitReplicas();
        cluster.node(0).tables().table(TABLE).recordView().upsertAll(null, rows(1));
    }

    private void awaitReplicas() {
        Awaitility.await().atMost(60, SECONDS).untilAsserted(() -> {
            for (var node : cluster.runningNodes().collect(Collectors.toList())) {
                IgniteImpl ignite = unwrapIgniteImpl(node);
                assertNotNull(ignite.tables().table(TABLE));
                int zoneId = unwrapTableImpl(ignite.tables().table(TABLE)).internalTable().zoneId();
                for (int part = 0; part < PARTITIONS; part++) {
                    ZonePartitionId group = new ZonePartitionId(zoneId, part);
                    TokenizedAssignments peers = ignite.placementDriver().getAssignments(group, ignite.clock().now()).get(10, SECONDS);
                    assertNotNull(peers);
                    assertEquals(3, peers.nodes().size());
                    if (peers.nodes().stream().anyMatch(peer -> peer.isPeer() && peer.consistentId().equals(ignite.name()))) {
                        assertTrue(ignite.replicaManager().isReplicaReady(group));
                    }
                }
            }
        });
    }

    private Map<String, Integer> primaryCounts() throws Exception {
        IgniteImpl ignite = unwrapIgniteImpl(cluster.node(0));
        int zoneId = unwrapTableImpl(ignite.tables().table(TABLE)).internalTable().zoneId();
        Map<String, Integer> counts = new TreeMap<>();
        cluster.runningNodes().forEach(node -> counts.put(node.name(), 0));
        long deadline = System.nanoTime() + SECONDS.toNanos(30);
        for (int part = 0; part < PARTITIONS; part++) {
            long remaining = deadline - System.nanoTime();
            assertTrue(remaining > 0, "Primary snapshot exhausted its total budget");
            String holder = ignite.placementDriver().awaitPrimaryReplica(
                    new ZonePartitionId(zoneId, part), ignite.clock().now(), remaining, NANOSECONDS
            ).get(remaining, NANOSECONDS).getLeaseholder();
            counts.merge(holder, 1, Integer::sum);
        }
        return counts;
    }

    private static List<Tuple> rows(long generation) {
        return IntStream.range(0, ROWS).mapToObj(id -> Tuple.create().set("id", id)
                .set("serial", generation).set("payload", payload(generation))).collect(Collectors.toList());
    }

    private static String payload(long generation) {
        return generation + ":" + PAYLOAD;
    }

    private static long checkAllViews(Table table, Transaction tx, Long expected) {
        Tuple first = table.recordView().get(tx, Tuple.create().set("id", 0));
        assertNotNull(first);
        long generation = first.longValue("serial");
        if (expected != null) {
            assertEquals(expected.longValue(), generation);
        }
        List<Integer> ids = IntStream.range(0, READ_KEYS).boxed().collect(Collectors.toCollection(ArrayList::new));
        ids.add(0);
        ids.add(MISSING);
        List<Tuple> keys = ids.stream().map(id -> Tuple.create().set("id", id)).collect(Collectors.toList());
        List<Tuple> binaryRows = table.recordView().getAll(tx, keys);
        List<Row> typedRows = table.recordView(Row.class).getAll(tx, ids.stream().map(Row::new).collect(Collectors.toList()));
        Map<Tuple, Tuple> binaryValues = table.keyValueView().getAll(tx, keys);
        Map<Integer, Value> typedValues = table.keyValueView(Integer.class, Value.class).getAll(tx, ids);
        assertEquals(ids.size(), binaryRows.size());
        assertEquals(ids.size(), typedRows.size());
        assertEquals(READ_KEYS, binaryValues.size());
        assertEquals(READ_KEYS, typedValues.size());
        for (int i = 0; i < ids.size(); i++) {
            int id = ids.get(i);
            if (id == MISSING) {
                assertNull(binaryRows.get(i));
                assertNull(typedRows.get(i));
                assertNull(binaryValues.get(keys.get(i)));
                assertNull(typedValues.get(id));
            } else {
                assertEquals(id, binaryRows.get(i).intValue("id"));
                assertEquals(generation, binaryRows.get(i).longValue("serial"));
                assertEquals(payload(generation), binaryRows.get(i).stringValue("payload"));
                assertNotNull(typedRows.get(i));
                assertEquals(id, typedRows.get(i).id);
                assertEquals(generation, typedRows.get(i).serial);
                assertEquals(payload(generation), typedRows.get(i).payload);
                assertEquals(generation, binaryValues.get(keys.get(i)).longValue("serial"));
                assertEquals(payload(generation), binaryValues.get(keys.get(i)).stringValue("payload"));
                assertEquals(generation, typedValues.get(id).serial);
                assertEquals(payload(generation), typedValues.get(id).payload);
            }
        }
        assertEquals(generation, table.recordView(Row.class).get(tx, new Row(0)).serial);
        assertEquals(generation, table.keyValueView().get(tx, keys.get(0)).longValue("serial"));
        assertEquals(generation, table.keyValueView(Integer.class, Value.class).get(tx, 0).serial);
        return generation;
    }

    /** Typed RecordView mapping. */
    public static class Row {
        public int id;
        public long serial;
        public String payload;

        public Row() {
        }

        Row(int id) {
            this.id = id;
        }
    }

    /** Typed KeyValueView mapping. */
    public static class Value {
        public long serial;
        public String payload;
    }

    private static Map<String, Long> counters(List<SendObserver> observers) {
        Map<String, Long> result = new TreeMap<>();
        observers.forEach(observer -> observer.counts.forEach((key, value) -> result.merge(key, value.sum(), Long::sum)));
        return result;
    }

    private static Map<String, Long> difference(Map<String, Long> after, Map<String, Long> before) {
        Map<String, Long> result = new TreeMap<>();
        after.forEach((key, value) -> {
            long delta = value - before.getOrDefault(key, 0L);
            if (delta != 0) {
                result.put(key, delta);
            }
        });
        return result;
    }

    private static class SendObserver implements AutoCloseable {
        private final DefaultMessagingService service;
        private final BiPredicate<String, NetworkMessage> original;
        private final Map<String, LongAdder> counts = new ConcurrentHashMap<>();

        SendObserver(IgniteImpl node) {
            service = (DefaultMessagingService) node.clusterService().messagingService();
            original = service.dropMessagesPredicate();
            service.dropMessages((recipient, message) -> {
                boolean dropped = original != null && original.test(recipient, message);
                if (!dropped) {
                    String direction = node.name().equals(recipient) ? "local." : "remote.";
                    String kind = message instanceof ReadOnlySingleRowPkReplicaRequest ? "RO_GET"
                            : message instanceof ReadOnlyMultiRowPkReplicaRequest ? "RO_GET_ALL" : message.getClass().getSimpleName();
                    add(direction + kind, 1);
                    if (message instanceof ReplicaResponse) {
                        long bytes = rowPayloadBytes(((ReplicaResponse) message).result());
                        if (bytes != 0) {
                            add(direction + "ROW_PAYLOAD_BYTES", bytes);
                        }
                    }
                }
                return dropped;
            });
        }

        private void add(String key, long count) {
            counts.computeIfAbsent(key, ignored -> new LongAdder()).add(count);
        }

        private static long rowPayloadBytes(Object value) {
            if (value instanceof BinaryRow) {
                return ((BinaryRow) value).tupleSlice().remaining();
            }
            if (value instanceof Collection) {
                return ((Collection<?>) value).stream().mapToLong(SendObserver::rowPayloadBytes).sum();
            }
            return 0;
        }

        @Override
        public void close() {
            if (original == null) {
                service.stopDroppingMessages();
            } else {
                service.dropMessages(original);
            }
        }
    }
}
