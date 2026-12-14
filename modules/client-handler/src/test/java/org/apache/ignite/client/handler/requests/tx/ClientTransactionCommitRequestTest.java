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

package org.apache.ignite.client.handler.requests.tx;

import static org.apache.ignite.client.handler.requests.tx.ClientTransactionCommitRequest.merge;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.table.InternalTable;
import org.apache.ignite.internal.tx.InternalTransaction;
import org.apache.ignite.internal.tx.PendingTxPartitionEnlistment;
import org.junit.jupiter.api.Test;

/** Tests merging direct enlistments from the client during transaction finish. */
class ClientTransactionCommitRequestTest {
    private static final int PARTITION_ID = 0;

    private static final ZonePartitionId GROUP_ID = new ZonePartitionId(1, PARTITION_ID);

    private static final int FIRST_TABLE = 2;

    private static final int SECOND_TABLE = 3;

    private static final String PRIMARY = "primary";

    private final InternalTable table = mock(InternalTable.class);

    private final InternalTransaction tx = mock(InternalTransaction.class);

    private final PendingTxPartitionEnlistment existing = new PendingTxPartitionEnlistment(PRIMARY, 1, FIRST_TABLE);

    ClientTransactionCommitRequestTest() {
        when(table.tableId()).thenReturn(SECOND_TABLE);
        when(table.targetReplicationGroupId(PARTITION_ID)).thenReturn(GROUP_ID);
        when(tx.enlistedPartition(GROUP_ID)).thenReturn(existing);
    }

    @Test
    void includesAdditionalColocatedTableInCommit() {
        assertTrue(merge(table, PARTITION_ID, PRIMARY, 1, tx, true));

        verify(tx).enlist(GROUP_ID, SECOND_TABLE, PRIMARY, 1);
    }

    @Test
    void rejectsCommitWithDifferentConsistencyToken() {
        assertFalse(merge(table, PARTITION_ID, PRIMARY, 2, tx, true));

        verify(tx).enlistedPartition(GROUP_ID);
        verifyNoMoreInteractions(tx);
    }

    @Test
    void includesAdditionalColocatedTableInRollbackEvenWithDifferentConsistencyToken() {
        assertTrue(merge(table, PARTITION_ID, PRIMARY, 2, tx, false));

        verify(tx).enlist(GROUP_ID, SECOND_TABLE, PRIMARY, 2);
    }
}
