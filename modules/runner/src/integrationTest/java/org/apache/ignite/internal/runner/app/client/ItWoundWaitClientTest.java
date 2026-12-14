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

package org.apache.ignite.internal.runner.app.client;

import static org.apache.ignite.internal.client.proto.ProtocolBitmaskFeature.SQL_DIRECT_TX_MAPPING;
import static org.apache.ignite.internal.client.proto.ProtocolBitmaskFeature.TX_DIRECT_MAPPING;
import static org.apache.ignite.internal.util.ExceptionUtils.hasCause;
import static org.apache.ignite.lang.ErrorGroups.Transactions.TX_KILLED_ERR;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.IntStream;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.client.TcpIgniteClient;
import org.apache.ignite.internal.testframework.WithSystemProperty;
import org.apache.ignite.internal.tx.impl.TxManagerImpl;
import org.apache.ignite.table.Tuple;
import org.apache.ignite.table.mapper.Mapper;
import org.apache.ignite.tx.RetriableTransactionException;
import org.apache.ignite.tx.TransactionException;
import org.junit.jupiter.api.Test;

/** A remote coordinator must abort a wounded explicit transaction, including all of its enlisted partitions. */
@WithSystemProperty(key = TxManagerImpl.WOUND_WAIT_PROPERTY, value = "true")
class ItWoundWaitClientTest extends ItAbstractThinClientTest {
    @Test
    void remoteVictimCannotCommitOrExposePartialWrites() {
        try (
                IgniteClient first = IgniteClient.builder().addresses(getClientAddresses().get(0)).operationTimeout(10_000).build();
                IgniteClient second = IgniteClient.builder().addresses(getClientAddresses().get(1)).operationTimeout(10_000).build()
        ) {
            var channels = ((TcpIgniteClient) second).channel().channels();
            assertFalse(channels.isEmpty());
            channels.forEach(ch -> {
                assertFalse(ch.protocolContext().isFeatureSupported(TX_DIRECT_MAPPING));
                assertFalse(ch.protocolContext().isFeatureSupported(SQL_DIRECT_TX_MAPPING));
            });

            var table = first.tables().table(TABLE_NAME);
            var winner = table.keyValueView(Mapper.of(Integer.class), Mapper.of(String.class));
            var victim = second.tables().table(TABLE_NAME).keyValueView(Mapper.of(Integer.class), Mapper.of(String.class));
            var keys = IntStream.range(0, 32).boxed().collect(java.util.stream.Collectors.toList());
            keys.forEach(key -> winner.put(null, key, "initial"));
            int target = keys.stream().filter(key -> {
                var partition = table.partitionManager().partitionAsync(Tuple.create().set(COLUMN_KEY, key)).join();
                return !table.partitionManager().primaryReplicaAsync(partition).join().name().equals(server(1).name());
            }).findFirst().orElseThrow();

            var older = first.transactions().begin();
            winner.put(older, -1, "start-before-victim");
            var younger = second.transactions().begin();
            keys.forEach(key -> victim.put(younger, key, "uncommitted"));

            winner.put(older, target, "winner");
            older.commit();
            var error = assertThrows(TransactionException.class, younger::commit);
            assertEquals(TX_KILLED_ERR, error.code());
            assertTrue(hasCause(error, RetriableTransactionException.class));

            var actual = winner.getAll(null, keys);
            keys.forEach(key -> assertEquals(key == target ? "winner" : "initial", actual.get(key)));
        }
    }
}
