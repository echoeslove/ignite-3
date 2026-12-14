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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.ignite.internal.TestDefaultProfilesNames.DEFAULT_AIPERSIST_PROFILE_NAME;
import static org.apache.ignite.internal.TestWrappers.unwrapIgniteImpl;
import static org.apache.ignite.internal.TestWrappers.unwrapTableImpl;
import static org.apache.ignite.internal.lang.IgniteSystemProperties.COLOCATION_FEATURE_FLAG;
import static org.apache.ignite.internal.sql.engine.util.SqlTestUtils.executeUpdate;
import static org.apache.ignite.internal.testframework.IgniteTestUtils.await;
import static org.apache.ignite.internal.testframework.IgniteTestUtils.bypassingThreadAssertions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.IntStream;
import org.apache.ignite.Ignite;
import org.apache.ignite.internal.ClusterConfiguration;
import org.apache.ignite.internal.ClusterPerTestIntegrationTest;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.catalog.descriptors.CatalogZoneDescriptor;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.logger.IgniteLogger;
import org.apache.ignite.internal.logger.Loggers;
import org.apache.ignite.internal.placementdriver.ReplicaMeta;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.storage.MvPartitionStorage;
import org.apache.ignite.internal.storage.ReadResult;
import org.apache.ignite.internal.table.RecordBinaryViewImpl;
import org.apache.ignite.internal.table.TableImpl;
import org.apache.ignite.internal.testframework.WithSystemProperty;
import org.apache.ignite.internal.util.Cursor;
import org.apache.ignite.internal.wrapper.Wrappers;
import org.apache.ignite.sql.ResultSet;
import org.apache.ignite.sql.SqlRow;
import org.apache.ignite.table.RecordView;
import org.apache.ignite.table.Tuple;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

/**
 * Verifies AIPersist data replication and follower catch-up in a three-node, three-replica cluster.
 *
 * <p>Hotfix2 downstream validation; not part of upstream IGNITE-26995, IGNITE-26996, or IGNITE-26998.</p>
 */
@WithSystemProperty(key = COLOCATION_FEATURE_FLAG, value = "true")
class ItAipersistThreeReplicaDataSyncTest extends ClusterPerTestIntegrationTest {
    private static final IgniteLogger LOG = Loggers.forClass(ItAipersistThreeReplicaDataSyncTest.class);

    private static final String ZONE_NAME = "THREE_REPLICA_ZONE";

    private static final String TABLE_NAME = "THREE_REPLICA_TABLE";

    private static final int PARTITION_ID = 0;

    private static final int INITIAL_ROWS = 10;

    private static final int HISTORY_VERSIONS = 50;

    private static final int VERSIONS_WRITTEN_WHILE_FOLLOWER_IS_OFFLINE = 20;

    private static final String INDEX_NAME = TABLE_NAME + "_INDEXED_VALUE_IDX";

    @Override
    protected int initialNodes() {
        return 3;
    }

    @Override
    protected int[] cmgMetastoreNodes() {
        return new int[]{0, 1, 2};
    }

    @Override
    protected void customizeConfiguration(ClusterConfiguration.Builder clusterConfigurationBuilder) {
        // Keep this standalone validation isolated from other local Ignite test clusters using the default ports.
        clusterConfigurationBuilder
                .basePort(13_344)
                .baseClientPort(11_800)
                .baseHttpPort(11_300)
                .baseHttpsPort(11_400);
    }

    @Test
    void writesAreReplicatedToAllThreeAipersistReplicasAfterFollowerRestart() {
        createThreeReplicaAipersistTable();

        Map<Integer, ExpectedRow> expectedRows = new LinkedHashMap<>();

        putRows(0, INITIAL_ROWS, expectedRows);
        updateHotRows(1, HISTORY_VERSIONS, expectedRows);
        awaitAllLocalReplicasContain(expectedRows);
        assertGcBacklogPresent();

        int followerIndex = followerNodeIndex();
        String followerName = cluster.node(followerIndex).name();

        LOG.info("DATA_SYNC stopping follower [node={}, initialRows={}]", followerName, expectedRows.size());

        cluster.stopNode(followerIndex);

        updateHotRows(HISTORY_VERSIONS + 1, VERSIONS_WRITTEN_WHILE_FOLLOWER_IS_OFFLINE, expectedRows);

        cluster.startNode(followerIndex);

        awaitAllLocalReplicasContain(expectedRows);
        releaseLowWatermarkAndAwaitMvgcConvergence();
        assertLatestRowsAreReachableThroughStableIndex(expectedRows);

        for (int nodeIndex = 0; nodeIndex < initialNodes(); nodeIndex++) {
            Ignite node = cluster.node(nodeIndex);
            MvPartitionStorage storage = localPartitionStorage(node);

            LOG.info(
                    "DATA_SYNC_REPLICA node={} rows={} lastAppliedIndex={} lastAppliedTerm={}",
                    node.name(),
                    expectedRows.size(),
                    bypassingThreadAssertions(storage::lastAppliedIndex),
                    bypassingThreadAssertions(storage::lastAppliedTerm)
            );
        }

        LOG.info(
                "DATA_SYNC_RESULT=PASS nodes={} replicas={} rows={} versionsPerHotRow={} restartedFollower={}",
                initialNodes(),
                initialNodes(),
                expectedRows.size(),
                HISTORY_VERSIONS + VERSIONS_WRITTEN_WHILE_FOLLOWER_IS_OFFLINE + 1,
                followerName
        );
    }

    private void createThreeReplicaAipersistTable() {
        assertEquals(initialNodes(), cluster.runningNodes().count());

        cluster.doInSession(0, session -> {
            executeUpdate(
                    "create zone " + ZONE_NAME + " (partitions 1, replicas " + initialNodes() + ")"
                            + " storage profiles ['" + DEFAULT_AIPERSIST_PROFILE_NAME + "'];",
                    session
            );
            executeUpdate(
                    "create table " + TABLE_NAME
                            + " (key int primary key, generation int not null, indexed_value int not null, val varchar(64))"
                            + " zone " + ZONE_NAME + " storage profile '" + DEFAULT_AIPERSIST_PROFILE_NAME + "';",
                    session
            );
            executeUpdate("create index " + INDEX_NAME + " on " + TABLE_NAME + " (indexed_value);", session);
        });

        Awaitility.await().atMost(60, SECONDS).ignoreExceptions().untilAsserted(() -> {
            assertEquals(initialNodes(), cluster.runningNodes().count());

            cluster.runningNodes().forEach(node -> {
                IgniteImpl ignite = unwrapIgniteImpl(node);
                CatalogZoneDescriptor zone = ignite.catalogManager().activeCatalog(ignite.clockService().nowLong()).zone(ZONE_NAME);

                assertNotNull(zone, "Zone must be visible on " + node.name());
                assertEquals(initialNodes(), zone.replicas(), "Zone replica count on " + node.name());
                assertNotNull(localPartitionStorage(node), "Local replica must exist on " + node.name());
            });
        });
    }

    private void putRows(int firstKey, int count, Map<Integer, ExpectedRow> expectedRows) {
        RecordView<Tuple> view = cluster.aliveNode().tables().table(TABLE_NAME).recordView();

        IntStream.range(firstKey, firstKey + count).forEach(key -> {
            ExpectedRow row = new ExpectedRow(0, key, "value-" + key + "-0");

            view.upsert(null, tuple(key, row));
            expectedRows.put(key, row);
        });
    }

    private void updateHotRows(int firstGeneration, int versionCount, Map<Integer, ExpectedRow> expectedRows) {
        RecordView<Tuple> view = cluster.aliveNode().tables().table(TABLE_NAME).recordView();

        for (int generation = firstGeneration; generation < firstGeneration + versionCount; generation++) {
            for (int key = 0; key < INITIAL_ROWS; key++) {
                ExpectedRow row = new ExpectedRow(generation, key, "value-" + key + '-' + generation);

                view.upsert(null, tuple(key, row));
                expectedRows.put(key, row);
            }
        }
    }

    private static Tuple tuple(int key, ExpectedRow row) {
        return Tuple.create()
                .set("key", key)
                .set("generation", row.generation())
                .set("indexed_value", row.indexedValue())
                .set("val", row.value());
    }

    private int followerNodeIndex() {
        IgniteImpl node = unwrapIgniteImpl(cluster.aliveNode());
        TableImpl table = unwrapTableImpl(node.tables().table(TABLE_NAME));
        ReplicaMeta primary = await(node.placementDriver().awaitPrimaryReplica(
                new ZonePartitionId(table.internalTable().zoneId(), PARTITION_ID),
                node.clock().now(),
                30,
                SECONDS
        ));

        assertNotNull(primary);

        return IntStream.range(0, initialNodes())
                .filter(index -> !cluster.node(index).name().equals(primary.getLeaseholder()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("A follower was not found"));
    }

    private void awaitAllLocalReplicasContain(Map<Integer, ExpectedRow> expectedRows) {
        Awaitility.await().atMost(60, SECONDS).ignoreExceptions().untilAsserted(() -> {
            assertEquals(initialNodes(), cluster.runningNodes().count());

            cluster.runningNodes().forEach(node -> assertEquals(
                    expectedRows,
                    localCommittedRows(node),
                    "Local AIPersist rows on " + node.name()
            ));
        });
    }

    private static Map<Integer, ExpectedRow> localCommittedRows(Ignite node) {
        return bypassingThreadAssertions(() -> {
            TableImpl table = unwrapTableImpl(node.tables().table(TABLE_NAME));
            RecordBinaryViewImpl view = Wrappers.unwrap(table.recordView(), RecordBinaryViewImpl.class);
            Map<Integer, ExpectedRow> rows = new LinkedHashMap<>();

            try (Cursor<ReadResult> cursor = localPartitionStorage(node).scan(HybridTimestamp.MAX_VALUE)) {
                while (cursor.hasNext()) {
                    ReadResult readResult = cursor.next();

                    assertFalse(readResult.isWriteIntent(), "No write intent is expected after a committed put");

                    Tuple tuple = view.binaryRowToTuple(null, readResult.binaryRow()).join();

                    assertNotNull(tuple);
                    ExpectedRow row = new ExpectedRow(
                            tuple.intValue("GENERATION"),
                            tuple.intValue("INDEXED_VALUE"),
                            tuple.stringValue("VAL")
                    );

                    assertNull(rows.put(tuple.intValue("KEY"), row), "Duplicate key in local storage");
                }
            }

            return rows;
        });
    }

    private static MvPartitionStorage localPartitionStorage(Ignite node) {
        TableImpl table = unwrapTableImpl(node.tables().table(TABLE_NAME));

        return table.internalTable().storage().getMvPartition(PARTITION_ID);
    }

    private void assertGcBacklogPresent() {
        cluster.runningNodes().forEach(node -> assertFalse(
                bypassingThreadAssertions(() -> localPartitionStorage(node).peek(HybridTimestamp.MAX_VALUE, 1)).isEmpty(),
                "Expected MVGC backlog on " + node.name()
        ));
    }

    private void releaseLowWatermarkAndAwaitMvgcConvergence() {
        cluster.runningNodes().forEach(node -> {
            IgniteImpl ignite = unwrapIgniteImpl(node);

            ignite.lowWatermark().updateLowWatermark(ignite.clock().now());
        });

        Awaitility.await().atMost(60, SECONDS).ignoreExceptions().untilAsserted(() -> cluster.runningNodes().forEach(node ->
                assertTrue(
                        bypassingThreadAssertions(() -> localPartitionStorage(node).peek(HybridTimestamp.MAX_VALUE, 1)).isEmpty(),
                        "MVGC backlog must converge on " + node.name()
                )
        ));
    }

    private void assertLatestRowsAreReachableThroughStableIndex(Map<Integer, ExpectedRow> expectedRows) {
        for (Map.Entry<Integer, ExpectedRow> entry : expectedRows.entrySet()) {
            try (ResultSet<SqlRow> rows = cluster.aliveNode().sql().execute(
                    null,
                    "select /*+ FORCE_INDEX(" + INDEX_NAME + ") */ generation, val from " + TABLE_NAME
                            + " where indexed_value = ?",
                    entry.getKey()
            )) {
                assertTrue(rows.hasNext(), "Stable index must contain key " + entry.getKey());

                SqlRow row = rows.next();
                assertEquals(entry.getValue().generation(), row.intValue("GENERATION"));
                assertEquals(entry.getValue().value(), row.stringValue("VAL"));
                assertFalse(rows.hasNext(), "Stable index must contain one row for key " + entry.getKey());
            }
        }
    }

    private static final class ExpectedRow {
        private final int generation;

        private final int indexedValue;

        private final String value;

        private ExpectedRow(int generation, int indexedValue, String value) {
            this.generation = generation;
            this.indexedValue = indexedValue;
            this.value = value;
        }

        private int generation() {
            return generation;
        }

        private int indexedValue() {
            return indexedValue;
        }

        private String value() {
            return value;
        }

        @Override
        public boolean equals(Object object) {
            if (this == object) {
                return true;
            }
            if (!(object instanceof ExpectedRow)) {
                return false;
            }
            ExpectedRow that = (ExpectedRow) object;

            return generation == that.generation && indexedValue == that.indexedValue && value.equals(that.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(generation, indexedValue, value);
        }

        @Override
        public String toString() {
            return "ExpectedRow[" + generation + ", " + indexedValue + ", " + value + ']';
        }
    }
}
