/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.ignite.internal.TestDefaultProfilesNames.DEFAULT_AIPERSIST_PROFILE_NAME;
import static org.apache.ignite.internal.TestWrappers.unwrapIgniteImpl;
import static org.apache.ignite.internal.TestWrappers.unwrapTableImpl;
import static org.apache.ignite.internal.lang.IgniteSystemProperties.COLOCATION_FEATURE_FLAG;
import static org.junit.jupiter.api.Assertions.*;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.internal.ClusterConfiguration;
import org.apache.ignite.internal.ClusterPerTestIntegrationTest;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.network.DefaultMessagingService;
import org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlyMultiRowPkReplicaRequest;
import org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlySingleRowPkReplicaRequest;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.replicator.message.ReplicaResponse;
import org.apache.ignite.internal.schema.BinaryRow;
import org.apache.ignite.internal.table.partition.HashPartition;
import org.apache.ignite.internal.testframework.WithSystemProperty;
import org.apache.ignite.raft.jraft.Status;
import org.apache.ignite.table.Table;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.tx.Transaction;
import org.apache.ignite.tx.TransactionOptions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Isolated, sustained traffic verification. Never touches an externally running cluster. */
@WithSystemProperty(key = COLOCATION_FEATURE_FLAG, value = "true")
class ItHotfix3AttributionTest extends ClusterPerTestIntegrationTest {
    private final boolean primaryOnly = Boolean.parseBoolean(System.getenv("HF3_PRIMARY_CONTROL"));
    private final Map<java.util.UUID, List<String>> routeTrace = new ConcurrentHashMap<>();
    private static final String TABLE = "HF3_SOAK";
    private static final String ZONE = "HF3_SOAK_ZONE";
    private static final int PARTITIONS = 32;
    private static final int ROWS = 32768;
    private static final int HOT = 256;
    private static final String PAD = "x".repeat(512);
    private final List<Integer> readers = new CopyOnWriteArrayList<>();
    private final Map<String, LongAdder> traffic = new ConcurrentHashMap<>();
    private final AtomicBoolean stopWriter = new AtomicBoolean();
    private final AtomicLong commits = new AtomicLong();
    private final AtomicLong writeErrors = new AtomicLong();
    private final AtomicLong readErrors = new AtomicLong();
    private final AtomicLong checks = new AtomicLong();
    private final AtomicLong readMaxMillis = new AtomicLong();
    private final ExecutorService tasks = Executors.newFixedThreadPool(2);
    private volatile String phase = "initializing";
    private boolean validateRoutes;
    private final boolean focusSnapshot = true; // Collect errors, but fail final acceptance after completing diagnostics.
    private long steadyReadFailures;
    private int zoneId;
    private Map<Integer, Set<String>> assignments;
    private final Map<Integer, Integer> partitionsByKey = new TreeMap<>();

    @Override protected int initialNodes() { return 3; }
    @Override protected int[] cmgMetastoreNodes() { return new int[]{0, 1, 2}; }
    @Override protected void customizeConfiguration(ClusterConfiguration.Builder builder) {
        builder.basePort(26344).baseClientPort(26800).baseHttpPort(26300).baseHttpsPort(26400);
    }
    @Override protected String getNodeBootstrapConfigTemplate() {
        return super.getNodeBootstrapConfigTemplate().replace(
                DEFAULT_AIPERSIST_PROFILE_NAME + ".engine: aipersist",
                DEFAULT_AIPERSIST_PROFILE_NAME + ".engine: aipersist, "
                        + DEFAULT_AIPERSIST_PROFILE_NAME + ".sizeBytes: 134217728");
    }

    private IgniteImpl impl(int index) { return unwrapIgniteImpl(cluster.node(index)); }
    private Table table(int index) { return cluster.node(index).tables().table(TABLE); }
    private static Tuple key(int id) { return Tuple.create().set("id", id); }
    private static String payload(long generation) { return generation + ":" + PAD; }
    private static List<Tuple> rows(int start, int count, long generation) {
        return IntStream.range(start, start + count).mapToObj(id -> key(id).set("serial", generation)
                .set("payload", payload(generation))).collect(Collectors.toList());
    }

    @Test
    @Timeout(value = 45, unit = java.util.concurrent.TimeUnit.MINUTES)
    void threeToFiveNodesWithContinuousWritesAndRecovery() throws Exception {
        for (int i = 0; i < 3; i++) { observe(i); readers.add(i); }
        cluster.node(0).sql().executeScript("CREATE ZONE " + ZONE
                + " (PARTITIONS 32, REPLICAS 3) STORAGE PROFILES ['" + DEFAULT_AIPERSIST_PROFILE_NAME + "'];"
                + "CREATE TABLE " + TABLE + " (id INT PRIMARY KEY, serial BIGINT, payload VARCHAR(1024)) ZONE "
                + ZONE + " STORAGE PROFILE '" + DEFAULT_AIPERSIST_PROFILE_NAME + "';"
                + "CREATE INDEX HF3_SOAK_SERIAL_IDX ON " + TABLE + " (serial, id);");
        zoneId = unwrapTableImpl(table(0)).internalTable().zoneId();
        awaitReady();
        for (int first = 0; first < ROWS; first += 256) table(0).recordView().upsertAll(null, rows(first, 256, 0));
        for (int i = 0; i < 3; i++) configureControl(i);
        for (int id = 0; id < HOT; id++) partitionsByKey.put(id,
                ((HashPartition) table(0).partitionManager().partitionAsync(key(id)).join()).partitionId());
        log.info("ATTRIBUTION_MODE primaryOnly={} (routing-only control, not an unmodified baseline binary)", primaryOnly);
        log.info("SOAK_SETUP rows={} payloadBytes={} partitions=32 replicas=3 pid={} work={}",
                ROWS, PAD.length(), ProcessHandle.current().pid(), cluster.nodeWorkDir(0));
        Future<?> writer = tasks.submit(this::writeContinuously);
        try {
            boolean focusExpansion = Boolean.parseBoolean(System.getenv("HF3_SOAK_FOCUS_EXPANSION"));
            runPhase("three-steady", focusSnapshot ? 30 : focusExpansion ? 120 : 300, true, false);
            if (!focusExpansion && !focusSnapshot) {
                restart(2, false, 180);
                restart(1, false, 180);
            }
            phase = "online-expand-3-to-5";
            Future<?> expansion = tasks.submit(() -> {
                cluster.startNode(3); observe(3);
                cluster.startNode(4); observe(4);
            });
            runPhase("online-expand-3-to-5", 120, false, false);
            expansion.get(180, SECONDS);
            readers.add(3); readers.add(4);
            awaitReady();
            assertTrue(assignments.values().stream().anyMatch(peers -> peers.contains(node(3).name())));
            assertTrue(assignments.values().stream().anyMatch(peers -> peers.contains(node(4).name())));
            awaitWriteProgress();
            runPhase("five-uniform-steady", 90, true, false);
            if (!focusSnapshot) {
                runPhase("five-affinity-steady", 180, true, true);
                restart(3, false, 180);
            }
            restart(3, false, 180);
            stopWriter.set(true);
            writer.get(45, SECONDS);
            awaitReady();
            verifyEveryRow();
            long snapshots = counter("remote.InstallSnapshotRequestImpl");
            log.info("SOAK_COVERAGE_COMPLETE steadyReadFailures={} readErrors={} writeErrors={} snapshots={}",
                    steadyReadFailures, readErrors.get(), writeErrors.get(), snapshots);
            assertEquals(0, steadyReadFailures, "Recorded steady-state read failures must fail final acceptance");
            log.info("SOAK_RESULT=PASS commits={} updatedRows={} readCycles={} readErrors={} writeErrors={} snapshots={} primary={} traffic={}",
                    commits.get(), commits.get() * HOT, checks.get(), readErrors.get(), writeErrors.get(), snapshots, primary(), snapshot());
        } finally {
            stopWriter.set(true);
            tasks.shutdownNow();
            tasks.awaitTermination(45, SECONDS);
        }
    }

    private void writeContinuously() {
        while (!stopWriter.get()) {
            try {
                table(0).recordView().upsertAll(null, rows(0, HOT, commits.get() + 1));
                commits.incrementAndGet();
            } catch (Exception e) {
                writeErrors.incrementAndGet();
                log.warn("SOAK_WRITE_ERROR phase=" + phase, e);
            }
            try { Thread.sleep(100); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
    }

    private void restart(int index, boolean fresh, int postSeconds) throws Exception {
        phase = "stop-" + index + (fresh ? "-fresh" : "-preserved");
        readers.remove(Integer.valueOf(index));
        log.info("SOAK_STOP_REQUEST node={} phase={} primary={}", index, phase, primary());
        Future<?> stopped = tasks.submit(() -> cluster.stopNode(index));
        runPhase(phase, 60, false, false);
        stopped.get(90, SECONDS);
        if (fresh) {
            // Only this test-owned node directory is moved. Keep the original data recoverable.
            var original = cluster.nodeWorkDir(index);
            var backup = original.resolveSibling(original.getFileName() + "-before-blank-rejoin");
            Files.move(original, backup);
            log.info("SOAK_WORK_BACKUP node={} path={}", index, backup);
            for (int part = 0; part < PARTITIONS; part++) {
                CompletableFuture<Status> done = new CompletableFuture<>();
                cluster.leaderServiceFor(new ZonePartitionId(zoneId, part)).getRaftNode().snapshot(done::complete, true);
                assertTrue(done.get(45, SECONDS).isOk());
            }
            log.info("SOAK_FORCED_SNAPSHOTS partitions=32 whileNodeOffline={}", index);
        }
        long started = System.nanoTime();
        Future<?> restored = tasks.submit(() -> { cluster.startNode(index); observe(index); });
        runPhase("rejoin-" + index + (fresh ? "-fresh" : "-preserved"), 30, false, false);
        restored.get(180, SECONDS);
        readers.add(index);
        awaitReady();
        // Successful local-first snapshot reads are part of the recovery gate, not just replica existence.
        checkViews(false);
        log.info("SOAK_REJOIN_READY node={} fresh={} elapsedMillis={} primary={}",
                index, fresh, (System.nanoTime() - started) / 1_000_000, primary());
        awaitWriteProgress();
        log.info("SOAK_WRITE_RECOVERED node={} fresh={} elapsedMillis={}", index, fresh,
                (System.nanoTime() - started) / 1_000_000);
        runPhase("post-rejoin-" + index + (fresh ? "-fresh" : "-preserved"), postSeconds, true, false);
    }

    private void awaitWriteProgress() {
        long before = commits.get();
        Awaitility.await().atMost(180, SECONDS).pollInterval(1, SECONDS)
                .until(() -> commits.get() >= before + 5);
    }

    private void runPhase(String name, int seconds, boolean strict, boolean affinity) throws Exception {
        phase = name;
        validateRoutes = strict;
        long begin = System.nanoTime();
        long beforeCommits = commits.get(), beforeReads = checks.get();
        long beforeWriteErrors = writeErrors.get(), beforeReadErrors = readErrors.get();
        Map<String, Long> beforeTraffic = snapshot();
        long nextSample = begin;
        log.info("SOAK_PHASE_BEGIN name={} readers={} durationSeconds={} strict={} affinity={}",
                name, readers, seconds, strict, affinity);
        while (System.nanoTime() - begin < SECONDS.toNanos(seconds)) {
            long readStarted = System.nanoTime();
            try {
                checkViews(affinity);
                checks.incrementAndGet();
            } catch (Exception e) {
                readErrors.incrementAndGet();
                log.warn("SOAK_READ_ERROR phase={} error={}", name, e.toString());
                if (strict) {
                    steadyReadFailures++;
                    if (!focusSnapshot) throw e;
                }
            }
            readMaxMillis.accumulateAndGet((System.nanoTime() - readStarted) / 1_000_000, Math::max);
            if (System.nanoTime() >= nextSample) {
                sample(name);
                nextSample = System.nanoTime() + SECONDS.toNanos(10);
            }
            Thread.sleep(200);
        }
        Map<String, Long> delta = snapshot();
        beforeTraffic.forEach((key, value) -> delta.merge(key, -value, Long::sum));
        long local = delta.getOrDefault("KV.local", 0L);
        long remote = delta.getOrDefault("KV.remote", 0L);
        if (commits.get() == beforeCommits || checks.get() == beforeReads) {
            log.warn("SOAK_AVAILABILITY_GAP phase={} commits={} reads={}", name,
                    commits.get() - beforeCommits, checks.get() - beforeReads);
        }
        if (strict) {
            assertTrue(commits.get() > beforeCommits, "Writes must progress in steady state");
            assertTrue(checks.get() > beforeReads, "Queries must progress in steady state");
            assertEquals(beforeWriteErrors, writeErrors.get(), "No write errors in steady state");
            if (!focusSnapshot) assertEquals(beforeReadErrors, readErrors.get());
            assertTrue(local > 0);
            if (!primaryOnly && (readers.size() == 3 || affinity)) assertEquals(0, remote, "Replica-local requests must not fetch remote rows");
            if (readers.size() == 5 && !affinity) assertTrue(remote > 0, "Non-replica nodes must use remote reads");
        }
        log.info("SOAK_PHASE_END name={} elapsedMillis={} commits={} reads={} writeErrors={} readErrors={} localRo={} remoteRo={} traffic={}",
                name, (System.nanoTime() - begin) / 1_000_000, commits.get() - beforeCommits, checks.get() - beforeReads,
                writeErrors.get() - beforeWriteErrors, readErrors.get() - beforeReadErrors, local, remote, delta);
    }

    private void checkViews(boolean affinity) throws Exception {
        Transaction tx = cluster.node(0).transactions().begin(new TransactionOptions().readOnly(true).timeoutMillis(15000));
        routeTrace.put(((org.apache.ignite.internal.tx.InternalTransaction) tx).id(), new CopyOnWriteArrayList<>());
        try {
            Long expected = null;
            for (int index : readers) {
                Table table = table(index);
                List<Tuple> keys = IntStream.range(0, HOT).filter(id -> !affinity
                        || assignments.get(partitionsByKey.get(id)).contains(node(index).name()))
                        .limit(32).mapToObj(ItHotfix3AttributionTest::key).collect(Collectors.toList());
                assertFalse(keys.isEmpty());
                long localBefore = counter("local.RO_GET") + counter("local.RO_GET_ALL");
                long remoteBefore = counter("remote.RO_GET") + counter("remote.RO_GET_ALL");
                Tuple first = traced(index, "record.get", tx, () -> table.recordView().get(tx, keys.get(0)));
                assertNotNull(first);
                long generation = first.longValue("serial");
                if (expected != null) assertEquals(expected.longValue(), generation);
                expected = generation;
                assertEquals(payload(generation), first.stringValue("payload"));
                Tuple value = traced(index, "kv.get", tx, () -> table.keyValueView().get(tx, keys.get(0)));
                assertEquals(generation, value.longValue("serial"));
                var records = traced(index, "record.getAll", tx, () -> table.recordView().getAll(tx, keys));
                var values = traced(index, "kv.getAll", tx, () -> table.keyValueView().getAll(tx, keys));
                assertEquals(keys.size(), records.size());
                assertEquals(keys.size(), values.size());
                for (int k = 0; k < keys.size(); k++) {
                    assertNotNull(records.get(k));
                    assertEquals(keys.get(k).intValue("id"), records.get(k).intValue("id"));
                    assertEquals(generation, records.get(k).longValue("serial"));
                    assertEquals(payload(generation), records.get(k).stringValue("payload"));
                    assertEquals(generation, values.get(keys.get(k)).longValue("serial"));
                    assertEquals(payload(generation), values.get(keys.get(k)).stringValue("payload"));
                }
                long localDelta = counter("local.RO_GET") + counter("local.RO_GET_ALL") - localBefore;
                long remoteDelta = counter("remote.RO_GET") + counter("remote.RO_GET_ALL") - remoteBefore;
                traffic.computeIfAbsent("KV.local", ignored -> new LongAdder()).add(localDelta);
                traffic.computeIfAbsent("KV.remote", ignored -> new LongAdder()).add(remoteDelta);
                traffic.computeIfAbsent("KV.node" + index + ".local", ignored -> new LongAdder()).add(localDelta);
                traffic.computeIfAbsent("KV.node" + index + ".remote", ignored -> new LongAdder()).add(remoteDelta);
                if (validateRoutes && !primaryOnly) {
                    Set<Integer> parts = keys.stream().map(k -> partitionsByKey.get(k.intValue("id"))).collect(Collectors.toSet());
                    long localParts = parts.stream().filter(p -> assignments.get(p).contains(node(index).name())).count();
                    boolean firstLocal = assignments.get(partitionsByKey.get(keys.get(0).intValue("id"))).contains(node(index).name());
                    assertEquals(2 * (localParts + (firstLocal ? 1 : 0)), localDelta, "Actual local send count on node " + index);
                    assertEquals(2 * (parts.size() - localParts + (firstLocal ? 0 : 1)), remoteDelta,
                            "Actual remote send count on node " + index);
                }
                traced(index, "sql.get", tx, () -> {
                try (var result = cluster.node(index).sql().execute(tx,
                        "SELECT id, serial, payload FROM " + TABLE + " WHERE id = ?", keys.get(0).intValue("id"))) {
                    assertTrue(result.hasNext());
                    var row = result.next();
                    assertEquals(generation, row.longValue("serial"));
                    assertEquals(payload(generation), row.stringValue("payload"));
                    assertFalse(result.hasNext());
                }
                return null;
                });
            }
            tx.commit();
        } finally {
            routeTrace.remove(((org.apache.ignite.internal.tx.InternalTransaction) tx).id());
            tx.rollback();
        }
    }

    private void awaitReady() {
        Awaitility.await().atMost(180, SECONDS).ignoreExceptions().untilAsserted(() -> {
            Map<Integer, Set<String>> current = new TreeMap<>();
            for (int p = 0; p < PARTITIONS; p++) {
                var group = new ZonePartitionId(zoneId, p);
                var assigned = impl(0).placementDriver().getAssignments(group, impl(0).clock().now()).get(10, SECONDS);
                assertNotNull(assigned);
                Set<String> peers = assigned.nodes().stream().filter(a -> a.isPeer()).map(a -> a.consistentId()).collect(Collectors.toSet());
                assertEquals(3, peers.size());
                for (String peer : peers) {
                    int index = readers.stream().filter(i -> node(i).name().equals(peer)).findFirst().orElseThrow();
                    assertTrue(impl(index).replicaManager().isReplicaReady(group));
                }
                current.put(p, peers);
            }
            assignments = current;
        });
        log.info("SOAK_ASSIGNMENTS {}", assignments);
    }

    private Map<String, Integer> primary() throws Exception {
        Map<String, Integer> result = new TreeMap<>();
        readers.forEach(i -> result.put(node(i).name(), 0));
        for (int p = 0; p < PARTITIONS; p++) {
            String holder = impl(0).placementDriver().awaitPrimaryReplica(new ZonePartitionId(zoneId, p),
                    impl(0).clock().now(), 10, SECONDS).get(10, SECONDS).getLeaseholder();
            result.merge(holder, 1, Integer::sum);
        }
        return result;
    }

    private void sample(String name) {
        long gcCount = 0, gcMillis = 0;
        for (var bean : ManagementFactory.getGarbageCollectorMXBeans()) {
            gcCount += Math.max(0, bean.getCollectionCount()); gcMillis += Math.max(0, bean.getCollectionTime());
        }
        log.info("SOAK_SAMPLE phase={} epochMs={} commits={} reads={} writeErrors={} readErrors={} maxReadMs={} heapUsed={} threads={} gcCount={} gcMs={} traffic={}",
                name, System.currentTimeMillis(), commits.get(), checks.get(), writeErrors.get(), readErrors.get(), readMaxMillis.get(),
                ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(),
                ManagementFactory.getThreadMXBean().getThreadCount(), gcCount, gcMillis, snapshot());
    }

    private void verifyEveryRow() throws Exception {
        long generation = commits.get();
        for (int index : readers) {
            Transaction tx = cluster.node(0).transactions().begin(new TransactionOptions().readOnly(true).timeoutMillis(60000));
            try {
                for (int first = 0; first < ROWS; first += 256) {
                    List<Tuple> keys = IntStream.range(first, first + 256).mapToObj(ItHotfix3AttributionTest::key).collect(Collectors.toList());
                    var actual = table(index).recordView().getAll(tx, keys);
                    for (int k = 0; k < keys.size(); k++) {
                        int id = first + k;
                        assertNotNull(actual.get(k));
                        assertEquals(id, actual.get(k).intValue("id"));
                        assertEquals(id < HOT ? generation : 0, actual.get(k).longValue("serial"));
                        assertEquals(payload(id < HOT ? generation : 0), actual.get(k).stringValue("payload"));
                    }
                }
                try (var result = cluster.node(index).sql().execute(tx,
                        "SELECT /*+ FORCE_INDEX(HF3_SOAK_SERIAL_IDX) */ COUNT(*) AS cnt FROM " + TABLE + " WHERE serial = ?", generation)) {
                    assertEquals(HOT, result.next().longValue("cnt"));
                }
                tx.commit();
            } finally {
                tx.rollback();
            }
            log.info("SOAK_FINAL_DATA node={} rows={} generation={} indexCount={}", index, ROWS, generation, HOT);
        }
    }

    private void observe(int index) {
        IgniteImpl ignite = impl(index);
        if (ignite.tables().table(TABLE) != null) configureControl(index);
        DefaultMessagingService messaging = (DefaultMessagingService) ignite.clusterService().messagingService();
        assertNull(messaging.dropMessagesPredicate());
        messaging.dropMessages((recipient, message) -> {
            if (message instanceof org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlyReplicaRequest) {
                var ro = (org.apache.ignite.internal.partition.replicator.network.replication.ReadOnlyReplicaRequest) message;
                List<String> trace = routeTrace.get(ro.transactionId());
                if (trace != null) {
                    String safe = "unavailable";
                    try {
                        int targetIndex = Integer.parseInt(recipient.substring(recipient.length() - 5)) - 26344;
                        int part = ((org.apache.ignite.internal.replicator.message.ZonePartitionIdMessage) ro.groupId()).partitionId();
                        var tracker = unwrapTableImpl(table(targetIndex)).internalTable().getPartitionSafeTimeTracker(part);
                        safe = tracker == null ? "null" : tracker.current().toString();
                    } catch (Exception ignored) { /* Concurrent topology change is a diagnostic observation. */ }
                    trace.add("from=" + index + " to=" + recipient + " group=" + ro.groupId()
                            + " readTs=" + ro.readTimestamp() + " safeTs=" + safe);
                }
            }
            String direction = ignite.name().equals(recipient) ? "local." : "remote.";
            String kind = message instanceof ReadOnlySingleRowPkReplicaRequest ? "RO_GET"
                    : message instanceof ReadOnlyMultiRowPkReplicaRequest ? "RO_GET_ALL" : message.getClass().getSimpleName();
            traffic.computeIfAbsent(direction + kind, ignored -> new LongAdder()).increment();
            if (message instanceof ReplicaResponse) {
                long bytes = bytes(((ReplicaResponse) message).result());
                if (bytes > 0) traffic.computeIfAbsent(direction + "ROW_PAYLOAD_BYTES", ignored -> new LongAdder()).add(bytes);
            }
            return false; // Observe actual send path, never inject loss.
        });
    }

    private void configureControl(int index) {
        if (!primaryOnly) return;
        try {
            var internal = unwrapTableImpl(table(index)).internalTable();
            var field = internal.getClass().getDeclaredField("localNodeSupplier");
            field.setAccessible(true);
            field.set(internal, (java.util.function.Supplier<Object>) () -> null);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private <T> T traced(int index, String api, Transaction tx, java.util.function.Supplier<T> call) {
        var internal = (org.apache.ignite.internal.tx.InternalTransaction) tx;
        var trace = routeTrace.get(internal.id());
        trace.clear();
        long started = System.nanoTime();
        boolean success = false;
        try {
            T result = call.get();
            success = true;
            return result;
        } catch (RuntimeException error) {
            log.warn("ATTRIBUTION_ERROR phase=" + phase + " node=" + index + " api=" + api + " tx=" + internal.id(), error);
            throw error;
        } finally {
            long millis = (System.nanoTime() - started) / 1_000_000;
            if (!success || millis >= 100) {
                log.info("ATTRIBUTION_OP phase={} primaryOnly={} node={} api={} tx={} elapsedMs={} success={} routes={}",
                        phase, primaryOnly, index, api, internal.id(), millis, success, new ArrayList<>(trace));
            }
        }
    }
    private static long bytes(Object result) {
        if (result instanceof BinaryRow) return ((BinaryRow) result).tupleSlice().remaining();
        if (result instanceof Collection<?>) return ((Collection<?>) result).stream().mapToLong(ItHotfix3AttributionTest::bytes).sum();
        return 0;
    }
    private long counter(String key) { return traffic.containsKey(key) ? traffic.get(key).sum() : 0; }
    private Map<String, Long> snapshot() {
        Map<String, Long> result = new TreeMap<>(); traffic.forEach((key, value) -> result.put(key, value.sum())); return result;
    }
}
