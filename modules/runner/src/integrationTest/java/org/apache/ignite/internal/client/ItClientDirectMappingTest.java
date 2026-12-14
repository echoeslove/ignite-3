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

package org.apache.ignite.internal.client;

import static org.apache.ignite.internal.TestDefaultProfilesNames.DEFAULT_AIPERSIST_PROFILE_NAME;
import static org.apache.ignite.internal.TestWrappers.unwrapTableViewInternal;
import static org.apache.ignite.internal.sql.engine.util.SqlTestUtils.executeUpdate;
import static org.apache.ignite.internal.testframework.IgniteTestUtils.bypassingThreadAssertions;
import static org.apache.ignite.internal.testframework.IgniteTestUtils.waitForCondition;
import static org.apache.ignite.internal.tx.test.ItTransactionTestUtils.withTx;
import static org.apache.ignite.internal.tx.test.ItTransactionTestUtils.withTxVoid;
import static org.apache.ignite.lang.ErrorGroups.Replicator.REPLICA_MISS_ERR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.apache.ignite.InitParametersBuilder;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.ClusterPerTestIntegrationTest;
import org.apache.ignite.internal.TestWrappers;
import org.apache.ignite.internal.app.IgniteImpl;
import org.apache.ignite.internal.client.table.ClientTable;
import org.apache.ignite.internal.client.tx.ClientTransaction;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.storage.ReadResult;
import org.apache.ignite.table.KeyValueView;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.tx.TransactionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Integration tests for the transactions running while the primary changes, not related to the tx recovery.
 */
public class ItClientDirectMappingTest extends ClusterPerTestIntegrationTest {
    /** Table name. */
    private static final String TABLE_NAME = "test_table";

    /** Nodes bootstrap configuration pattern. */
    private static final String NODE_BOOTSTRAP_CFG_TEMPLATE = "ignite {\n"
            + "  network: {\n"
            + "    port: {},\n"
            + "    nodeFinder: {\n"
            + "      netClusterNodes: [ {} ]\n"
            + "    }\n"
            + "  },\n"
            + "  clientConnector: { port:{} },\n"
            + "  rest.port: {},\n"
            + "  raft: { responseTimeoutMillis: 30000 },"
            + "  failureHandler.dumpThreadsOnFailure: false\n"
            + "}";

    @BeforeEach
    public void setup() throws Exception {
        String zoneSql = "create zone test_zone with partitions=5, replicas=1, storage_profiles='" + DEFAULT_AIPERSIST_PROFILE_NAME + "'";
        String sql = "create table " + TABLE_NAME + " (key int primary key, val varchar(20)) zone TEST_ZONE";

        cluster.doInSession(0, session -> {
            executeUpdate(zoneSql, session);
            executeUpdate(sql, session);
        });
    }

    @Override
    protected void customizeInitParameters(InitParametersBuilder builder) {
        super.customizeInitParameters(builder);

        builder.clusterConfiguration("ignite {"
                + "  transaction: {"
                + "      readOnlyTimeoutMillis: 30000,"
                + "      readWriteTimeoutMillis: 30000"
                + "  },"
                + "  replication: {"
                + "      rpcTimeoutMillis: 30000"
                + "  },"
                + "}");
    }

    @Test
    public void testBasicImplicit() {
        try (IgniteClient client0 = clientConnectedToNode(0)) {
            ClientTable table = (ClientTable) client0.tables().table(TABLE_NAME);
            KeyValueView<Tuple, Tuple> kvView = table.keyValueView();

            Tuple key = Tuple.create().set("key", 0);
            Tuple val = Tuple.create().set("val", "test0");

            kvView.put(null, key, val);
            Tuple val0 = kvView.get(null, key);
            assertTrue(Tuple.equals(val, val0));
        }
    }

    @Test
    public void testBasicExplicit() {
        try (IgniteClient client0 = clientConnectedToNode(0)) {
            ClientTable table = (ClientTable) client0.tables().table(TABLE_NAME);
            KeyValueView<Tuple, Tuple> kvView = table.keyValueView();

            Tuple key = Tuple.create().set("key", 0);
            Tuple val = Tuple.create().set("val", "test0");

            withTxVoid(client0.transactions(), tx -> kvView.put(tx, key, val));
            Tuple val0 = withTx(client0.transactions(), tx -> kvView.get(tx, key));
            assertTrue(Tuple.equals(val, val0));
        }
    }

    @Test
    public void commitsDirectWritesToEveryTableInTheSameZonePartition() throws Exception {
        cluster.doInSession(0, session -> {
            executeUpdate("create zone tx_anchor_zone (partitions 1, replicas 2) storage profiles ['"
                    + DEFAULT_AIPERSIST_PROFILE_NAME + "']", session);
            executeUpdate("create zone tx_colocated_zone (partitions 1, replicas 2) storage profiles ['"
                    + DEFAULT_AIPERSIST_PROFILE_NAME + "']", session);
            executeUpdate("create table tx_anchor (id int primary key) zone tx_anchor_zone", session);
            executeUpdate("create table tx_data (id int primary key) zone tx_colocated_zone", session);
            executeUpdate("create table tx_receipt (id int primary key) zone tx_colocated_zone", session);
        });

        cluster.transferPrimaryTo(0, cluster.solePartitionId("TX_ANCHOR_ZONE", "TX_ANCHOR"));
        cluster.transferPrimaryTo(1, cluster.solePartitionId("TX_COLOCATED_ZONE", "TX_DATA"));

        try (IgniteClient client = IgniteClient.builder().addresses(
                "localhost:" + igniteImpl(0).clientAddress().port(),
                "localhost:" + igniteImpl(1).clientAddress().port()
        ).build()) {
            assertTrue(waitForCondition(() -> client.connections().size() == 2, 5_000));

            var anchor = (ClientTable) client.tables().table("TX_ANCHOR");
            var data = (ClientTable) client.tables().table("TX_DATA");
            var receipt = (ClientTable) client.tables().table("TX_RECEIPT");
            String coordinator = igniteImpl(0).name();
            String participant = igniteImpl(1).name();
            assertTrue(waitForCondition(() -> anchor.getPartitionAssignment().join().equals(List.of(coordinator)), 5_000));
            assertTrue(waitForCondition(() -> data.getPartitionAssignment().join().equals(List.of(participant)), 5_000));
            assertTrue(waitForCondition(() -> receipt.getPartitionAssignment().join().equals(List.of(participant)), 5_000));

            var tx = client.transactions().begin();
            var row = Tuple.create().set("id", 1);

            anchor.recordView().upsert(tx, row);
            assertEquals(coordinator, ClientTransaction.get(tx).nodeName());
            assertTrue(ClientTransaction.get(tx).hasCommitPartition());

            data.recordView().upsert(tx, row);
            receipt.recordView().upsert(tx, row);
            assertEquals(2, ClientTransaction.get(tx).enlistedCount());

            tx.commit();
        }

        for (int nodeIndex = 0; nodeIndex < 2; nodeIndex++) {
            for (String tableName : List.of("TX_DATA", "TX_RECEIPT")) {
                var table = unwrapTableViewInternal(node(nodeIndex).tables().table(tableName));
                var storage = table.internalTable().storage().getMvPartition(0);

                assertTrue(waitForCondition(() -> bypassingThreadAssertions(() -> {
                    try (var cursor = storage.scan(HybridTimestamp.MAX_VALUE)) {
                        if (!cursor.hasNext()) {
                            return false;
                        }

                        ReadResult row = cursor.next();
                        return !row.isWriteIntent() && row.commitTimestamp() != null;
                    }
                }), 5_000), "Write remained uncommitted on " + tableName + ", node " + nodeIndex);
            }
        }
    }

    @Test
    public void refreshesPartitionAssignmentAfterReplicaMiss() throws Exception {
        cluster.doInSession(0, session -> {
            executeUpdate("create zone tx_refresh_zone (partitions 1, replicas 2) storage profiles ['"
                    + DEFAULT_AIPERSIST_PROFILE_NAME + "']", session);
            executeUpdate("create table tx_refresh_anchor (id int primary key) zone tx_refresh_zone", session);
            executeUpdate("create table tx_refresh_data (id int primary key) zone tx_refresh_zone", session);
        });

        cluster.transferPrimaryTo(0, cluster.solePartitionId("TX_REFRESH_ZONE", "TX_REFRESH_ANCHOR"));

        try (IgniteClient client = IgniteClient.builder().addresses(
                "localhost:" + igniteImpl(0).clientAddress().port(),
                "localhost:" + igniteImpl(1).clientAddress().port()
        ).build()) {
            assertTrue(waitForCondition(() -> client.connections().size() == 2, 5_000));

            ClientTable anchor = (ClientTable) client.tables().table("TX_REFRESH_ANCHOR");
            ClientTable data = (ClientTable) client.tables().table("TX_REFRESH_DATA");
            String primary = igniteImpl(0).name();
            assertTrue(waitForCondition(() -> anchor.getPartitionAssignment().join().equals(List.of(primary)), 5_000));
            assertTrue(waitForCondition(() -> data.getPartitionAssignment().join().equals(List.of(primary)), 5_000));

            var row = Tuple.create().set("id", 1);
            var tx = client.transactions().begin();
            anchor.recordView().upsert(tx, row);
            assertEquals(primary, ClientTransaction.get(tx).nodeName());
            assertTrue(ClientTransaction.get(tx).hasCommitPartition());

            // Model a cached old primary after a handover that did not advance the client's assignment watermark.
            var staleAssignment = data.getPartitionAssignment();
            staleAssignment.join().set(0, igniteImpl(1).name());

            TransactionException failure = assertThrows(TransactionException.class, () -> data.recordView().upsert(tx, row));
            assertEquals(REPLICA_MISS_ERR, failure.code());

            assertNotSame(staleAssignment, data.getPartitionAssignment());
            assertEquals(List.of(primary), data.getPartitionAssignment().join());

            withTxVoid(client.transactions(), nextTx -> {
                anchor.recordView().upsert(nextTx, row);
                data.recordView().upsert(nextTx, row);
            });
            assertEquals(row, data.recordView().get(null, row));
        }
    }

    @Test
    public void reconnectsToNewIncarnationOfPreferredNode() throws Exception {
        try (var client = (TcpIgniteClient) IgniteClient.builder().addresses(
                "localhost:" + igniteImpl(0).clientAddress().port(),
                "localhost:" + igniteImpl(1).clientAddress().port()
        ).backgroundReconnectInterval(100).build()) {
            assertTrue(waitForCondition(() -> client.connections().size() == 2, 5_000));

            String preferredNode = igniteImpl(1).name();
            var oldNode = client.channel().getChannelAsync(preferredNode).join().protocolContext().clusterNode();
            assertEquals(preferredNode, oldNode.name());

            cluster.restartNode(1);

            assertTrue(waitForCondition(() -> client.connections().stream()
                    .anyMatch(node -> preferredNode.equals(node.name()) && !oldNode.id().equals(node.id())), 10_000),
                    "The restarted node was not registered as a preferred connection");

            var reconnectedNode = client.channel().getChannelAsync(preferredNode).join().protocolContext().clusterNode();
            assertEquals(preferredNode, reconnectedNode.name());
            assertNotEquals(oldNode.id(), reconnectedNode.id());
        }
    }

    private IgniteClient clientConnectedToNode(int nodeIndex) {
        return IgniteClient.builder()
                .addresses("localhost:" + igniteImpl(nodeIndex).clientAddress().port())
                .build();
    }

    /**
     * Returns node bootstrap config template.
     *
     * @return Node bootstrap config template.
     */
    @Override
    protected String getNodeBootstrapConfigTemplate() {
        return NODE_BOOTSTRAP_CFG_TEMPLATE;
    }

    private IgniteImpl findNode(int startRange, int endRange, Predicate<IgniteImpl> filter) {
        return IntStream.range(startRange, endRange)
                .mapToObj(this::node)
                .map(TestWrappers::unwrapIgniteImpl)
                .filter(filter::test)
                .findFirst()
                .get();
    }

    private IgniteImpl findNodeByName(String leaseholder) {
        return findNode(0, initialNodes(), n -> leaseholder.equals(n.name()));
    }

    @Override
    protected int initialNodes() {
        return 2;
    }
}
