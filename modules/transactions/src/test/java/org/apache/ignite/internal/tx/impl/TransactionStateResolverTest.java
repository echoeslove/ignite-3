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

package org.apache.ignite.internal.tx.impl;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.apache.ignite.internal.hlc.HybridTimestamp.hybridTimestamp;
import static org.apache.ignite.internal.testframework.matchers.CompletableFutureMatcher.willCompleteSuccessfully;
import static org.apache.ignite.internal.tx.impl.TxMessageSender.TX_STATE_RESOLUTION_V2_ENABLED;
import static org.apache.ignite.internal.tx.impl.TxStateResolutionParameters.txStateResolutionParameters;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.ignite.internal.hlc.ClockService;
import org.apache.ignite.internal.hlc.HybridClock;
import org.apache.ignite.internal.hlc.HybridClockImpl;
import org.apache.ignite.internal.hlc.HybridTimestamp;
import org.apache.ignite.internal.hlc.TestClockService;
import org.apache.ignite.internal.network.ClusterNodeImpl;
import org.apache.ignite.internal.network.ClusterNodeResolver;
import org.apache.ignite.internal.network.InternalClusterNode;
import org.apache.ignite.internal.network.MessagingService;
import org.apache.ignite.internal.network.NetworkMessage;
import org.apache.ignite.internal.network.NetworkMessageHandler;
import org.apache.ignite.internal.network.RecipientLeftException;
import org.apache.ignite.internal.placementdriver.PlacementDriver;
import org.apache.ignite.internal.placementdriver.TestReplicaMetaImpl;
import org.apache.ignite.internal.replicator.ReplicaService;
import org.apache.ignite.internal.replicator.ZonePartitionId;
import org.apache.ignite.internal.replicator.message.ReplicaMessagesFactory;
import org.apache.ignite.internal.replicator.message.ReplicaRequest;
import org.apache.ignite.internal.storage.RowId;
import org.apache.ignite.internal.testframework.BaseIgniteAbstractTest;
import org.apache.ignite.internal.testframework.WithSystemProperty;
import org.apache.ignite.internal.tx.TransactionMeta;
import org.apache.ignite.internal.tx.TxManager;
import org.apache.ignite.internal.tx.TxState;
import org.apache.ignite.internal.tx.TxStateMeta;
import org.apache.ignite.internal.tx.message.TransactionMetaMessage;
import org.apache.ignite.internal.tx.message.TxMessageGroup;
import org.apache.ignite.internal.tx.message.TxMessagesFactory;
import org.apache.ignite.internal.tx.message.TxStateCommitPartitionRequestV2;
import org.apache.ignite.internal.tx.message.TxStateCoordinatorRequestV2;
import org.apache.ignite.internal.tx.message.TxStateResponse;
import org.apache.ignite.internal.util.Lazy;
import org.apache.ignite.network.NetworkAddress;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Tests for {@link TransactionStateResolver}.
 */
@ExtendWith(MockitoExtension.class)
public class TransactionStateResolverTest extends BaseIgniteAbstractTest {
    private static final TxMessagesFactory TX_MESSAGES_FACTORY = new TxMessagesFactory();

    private static final InternalClusterNode COORDINATOR_NODE =
            new ClusterNodeImpl(UUID.randomUUID(), "coordinator", new NetworkAddress("127.0.0.1", 10800), null);

    @Mock
    private TxManager txManager;

    @Mock
    private ClusterNodeResolver clusterNodeResolver;

    @Mock
    private MessagingService messagingService;

    @Mock
    private PlacementDriver placementDriver;

    @Mock
    private TxMessageSender txMessageSender;

    private final HybridClock clock = new HybridClockImpl();

    private final ClockService clockService = new TestClockService(clock);

    private TransactionStateResolver resolver;

    @BeforeEach
    void setUp() {
        resolver = new TransactionStateResolver(
                txManager,
                clockService,
                clusterNodeResolver,
                messagingService,
                new PlacementDriverHelper(placementDriver, clockService),
                txMessageSender,
                new TxRecoveryEngine(txManager, mock(ClusterNodeResolver.class)),
                new Lazy<>(() -> mock(InternalClusterNode.class)),
                Runnable::run
        );

        // Setup default mock for PlacementDriver to avoid timeouts.
        lenient().when(placementDriver.awaitPrimaryReplica(any(), any(), anyLong(), any()))
                .thenReturn(completedFuture(new TestReplicaMetaImpl(
                        COORDINATOR_NODE,
                        hybridTimestamp(1),
                        HybridTimestamp.MAX_VALUE
                )));
    }

    @Test
    @WithSystemProperty(key = TX_STATE_RESOLUTION_V2_ENABLED, value = "false")
    void sendsOriginalRequestTypesDuringRollingUpgrade() {
        assertSendsWireRequests(false);
    }

    @Test
    @WithSystemProperty(key = TX_STATE_RESOLUTION_V2_ENABLED, value = "true")
    void sendsExtendedTypesWhenExplicitlyEnabled() {
        assertSendsWireRequests(true);
    }

    private void assertSendsWireRequests(boolean extended) {
        ReplicaService replicaService = mock(ReplicaService.class);
        var sender = new TxMessageSender(messagingService, replicaService, clockService);
        var commitPartition = new ZonePartitionId(23, 7);
        var senderPartition = new ZonePartitionId(23, 9);
        var params = txStateResolutionParameters()
                .txId(UUID.randomUUID())
                .tableId(41)
                .commitGroupId(commitPartition)
                .senderGroupId(senderPartition)
                .senderCurrentConsistencyToken(2L)
                .readTimestamp(clock.now())
                .rowIdAndNewestCommitTimestamp(new RowId(9), clock.now())
                .build();

        when(messagingService.invoke(eq(COORDINATOR_NODE), any(), anyLong()))
                .thenReturn(completedFuture(TX_MESSAGES_FACTORY.txStateResponse().timestamp(clock.now()).build()));
        when(replicaService.invoke(eq(COORDINATOR_NODE.name()), any()))
                .thenReturn(completedFuture(null));

        sender.resolveTxStateFromCoordinator(params, COORDINATOR_NODE).join();
        TransactionMeta reply = sender.resolveTxStateFromCommitPartition(params, COORDINATOR_NODE.name(), 3L).join();

        var coordinatorCaptor = ArgumentCaptor.forClass(NetworkMessage.class);
        verify(messagingService).invoke(eq(COORDINATOR_NODE), coordinatorCaptor.capture(), anyLong());
        var commitCaptor = ArgumentCaptor.forClass(ReplicaRequest.class);
        verify(replicaService).invoke(eq(COORDINATOR_NODE.name()), commitCaptor.capture());

        if (extended) {
            var coordinator = assertInstanceOf(TxStateCoordinatorRequestV2.class, coordinatorCaptor.getValue());
            assertEquals(TxMessageGroup.TX_STATE_COORDINATOR_REQUEST_V2, coordinator.messageType());
            assertEquals(senderPartition, coordinator.senderGroupId().asReplicationGroupId());

            var commit = assertInstanceOf(TxStateCommitPartitionRequestV2.class, commitCaptor.getValue());
            assertEquals(TxMessageGroup.TX_STATE_COMMIT_PARTITION_REQUEST_V2, commit.messageType());
            assertEquals(params.rowId().uuid(), commit.rowId().uuid());
            assertNull(reply);
        } else {
            assertEquals(TxMessageGroup.TX_STATE_COORDINATOR_REQUEST, coordinatorCaptor.getValue().messageType());
            assertEquals(TxMessageGroup.TX_STATE_COMMIT_PARTITION_REQUEST, commitCaptor.getValue().messageType());
            assertEquals(TxState.PENDING, reply.txState());
        }
    }

    @Test
    void unknownCoordinatorStateUsesTheRequestsWireFormat() {
        resolver.start();
        var handler = ArgumentCaptor.forClass(NetworkMessageHandler.class);
        verify(messagingService).addMessageHandler(eq(TxMessageGroup.class), handler.capture());

        UUID txId = UUID.randomUUID();
        HybridTimestamp timestamp = clock.now();
        handler.getValue().onReceived(
                TX_MESSAGES_FACTORY.txStateCoordinatorRequest().txId(txId).readTimestamp(timestamp).build(), COORDINATOR_NODE, 1L
        );
        handler.getValue().onReceived(
                TX_MESSAGES_FACTORY.txStateCoordinatorRequestV2().txId(txId).readTimestamp(timestamp).build(), COORDINATOR_NODE, 2L
        );

        verify(messagingService).respond(eq(COORDINATOR_NODE),
                argThat(response -> ((TxStateResponse) response).txStateMeta() == null), eq(1L));
        verify(messagingService).respond(eq(COORDINATOR_NODE),
                argThat(response -> ((TxStateResponse) response).txStateMeta() != null
                        && ((TxStateResponse) response).txStateMeta().txState() == TxState.UNKNOWN), eq(2L));
    }

    @Test
    void testResolveTxStateFromCoordinatorWithNullResponse() {
        UUID txId = UUID.randomUUID();
        UUID coordinatorId = COORDINATOR_NODE.id();
        ZonePartitionId commitPartitionId = new ZonePartitionId(1, 0);
        HybridTimestamp timestamp = clock.now();

        TxStateMeta pendingMeta = new TxStateMeta(TxState.PENDING, coordinatorId, commitPartitionId, null, null, null);

        when(txManager.stateMeta(txId)).thenReturn(pendingMeta);
        when(clusterNodeResolver.getById(coordinatorId)).thenReturn(COORDINATOR_NODE);

        // Mock TxStateResponse with null txStateMeta.
        TxStateResponse response = TX_MESSAGES_FACTORY.txStateResponse()
                .txStateMeta(null)
                .timestamp(timestamp)
                .build();

        when(txMessageSender.resolveTxStateFromCoordinator(
                    argThat(p -> txId.equals(p.txId())),
                    any(InternalClusterNode.class)
                ))
                .thenReturn(completedFuture(response));

        // Mock the commit partition resolution to complete the future.
        when(txMessageSender.resolveTxStateFromCommitPartition(
                    any(TxStateResolutionParameters.class),
                    any(String.class),
                    any(Long.class))
                )
                .thenReturn(completedFuture(pendingMeta));

        CompletableFuture<TransactionMeta> result = resolver.resolveTxState(
                txStateResolutionParameters()
                        .txId(txId)
                        .tableId(1)
                        .commitGroupId(commitPartitionId)
                        .readTimestamp(timestamp)
                        .senderGroupId(commitPartitionId)
                        .senderCurrentConsistencyToken(timestamp.longValue())
                        .build()
        );

        assertThat(result, willCompleteSuccessfully());

        // Verify that coordinator was called with InternalClusterNode.
        ArgumentCaptor<InternalClusterNode> nodeCaptor = ArgumentCaptor.forClass(InternalClusterNode.class);
        verify(txMessageSender).resolveTxStateFromCoordinator(
                argThat(p -> txId.equals(p.txId())),
                nodeCaptor.capture()
        );
        assertEquals(COORDINATOR_NODE, nodeCaptor.getValue());

        // Verify fallback to commit partition was called.
        verify(txMessageSender).resolveTxStateFromCommitPartition(
                argThat(p -> txId.equals(p.txId()) && commitPartitionId.equals(p.commitGroupId())),
                any(String.class),
                any(Long.class)
        );
    }

    @Test
    void testResolveTxStateFromRestartedCoordinator() {
        UUID txId = UUID.randomUUID();
        UUID coordinatorId = COORDINATOR_NODE.id();
        ZonePartitionId commitPartitionId = new ZonePartitionId(1, 0);
        HybridTimestamp timestamp = clock.now();

        TxStateMeta pendingMeta = new TxStateMeta(TxState.PENDING, coordinatorId, commitPartitionId, null, null, null);

        when(txManager.stateMeta(txId)).thenReturn(pendingMeta);
        when(clusterNodeResolver.getById(coordinatorId)).thenReturn(COORDINATOR_NODE);

        CompletableFuture<TxStateResponse> failedFuture = CompletableFuture.failedFuture(new RecipientLeftException());

        when(txMessageSender.resolveTxStateFromCoordinator(
                    argThat(p -> txId.equals(p.txId())),
                    any(InternalClusterNode.class))
                )
                .thenReturn(failedFuture);
        // Mock the commit partition resolution to complete the future.
        TxStateMeta abandonedMeta = new TxStateMeta(TxState.ABANDONED, coordinatorId, commitPartitionId, null, null, null);
        when(txMessageSender.resolveTxStateFromCommitPartition(
                    argThat(p -> txId.equals(p.txId()) && commitPartitionId.equals(p.commitGroupId())),
                    any(String.class),
                    any(Long.class)
                ))
                .thenReturn(completedFuture(abandonedMeta));

        CompletableFuture<TransactionMeta> result = resolver.resolveTxState(
                txStateResolutionParameters()
                        .txId(txId)
                        .tableId(1)
                        .commitGroupId(commitPartitionId)
                        .readTimestamp(timestamp)
                        .senderGroupId(commitPartitionId)
                        .senderCurrentConsistencyToken(timestamp.longValue())
                        .build()
        );

        assertThat(result, willCompleteSuccessfully());
        // Verify that transaction was marked as abandoned.
        ArgumentCaptor<Function<TxStateMeta, TxStateMeta>> updaterCaptor = ArgumentCaptor.forClass(Function.class);
        verify(txManager, atLeastOnce()).updateTxMeta(eq(txId), updaterCaptor.capture());
        // Passed state updater should result in abandon state.
        TxStateMeta afterUpdateState = updaterCaptor.getValue().apply(pendingMeta);
        assertEquals(TxState.ABANDONED, afterUpdateState.txState());
        // Verify fallback to commit partition was called.
        verify(txMessageSender).resolveTxStateFromCommitPartition(
                argThat(p -> txId.equals(p.txId()) && commitPartitionId.equals(p.commitGroupId())),
                any(String.class),
                any(Long.class)
        );
    }

    @Test
    void testResolveTxStateFromCoordinatorWithValidResponse() {
        UUID txId = UUID.randomUUID();
        UUID coordinatorId = COORDINATOR_NODE.id();
        ZonePartitionId commitPartitionId = new ZonePartitionId(1, 0);
        HybridTimestamp timestamp = clock.now();

        TxStateMeta pendingMeta = new TxStateMeta(TxState.PENDING, coordinatorId, commitPartitionId, null, null, null);
        TxStateMeta committedMeta = new TxStateMeta(TxState.COMMITTED, coordinatorId, commitPartitionId, timestamp, null, null);

        when(txManager.stateMeta(txId)).thenReturn(pendingMeta);
        when(clusterNodeResolver.getById(coordinatorId)).thenReturn(COORDINATOR_NODE);

        // Create a valid TransactionMetaMessage.
        TransactionMetaMessage metaMessage = committedMeta.toTransactionMetaMessage(
                new ReplicaMessagesFactory(),
                TX_MESSAGES_FACTORY
        );

        TxStateResponse response = TX_MESSAGES_FACTORY.txStateResponse()
                .txStateMeta(metaMessage)
                .timestamp(timestamp)
                .build();

        when(txMessageSender.resolveTxStateFromCoordinator(
                    argThat(p -> txId.equals(p.txId())),
                    any(InternalClusterNode.class)
                ))
                .thenReturn(completedFuture(response));

        CompletableFuture<TransactionMeta> result = resolver.resolveTxState(
                txStateResolutionParameters()
                        .txId(txId)
                        .tableId(1)
                        .commitGroupId(commitPartitionId)
                        .readTimestamp(timestamp)
                        .senderGroupId(commitPartitionId)
                        .senderCurrentConsistencyToken(timestamp.longValue())
                        .build()
        );

        assertThat(result, willCompleteSuccessfully());

        // Verify that coordinator was called with InternalClusterNode.
        ArgumentCaptor<InternalClusterNode> nodeCaptor = ArgumentCaptor.forClass(InternalClusterNode.class);
        verify(txMessageSender).resolveTxStateFromCoordinator(
                argThat(p -> txId.equals(p.txId())),
                nodeCaptor.capture()
        );
        assertEquals(COORDINATOR_NODE, nodeCaptor.getValue());

        // Verify that commit partition fallback was NOT called.
        verify(txMessageSender, never())
                .resolveTxStateFromCommitPartition(
                        argThat(p -> txId.equals(p.txId()) && commitPartitionId.equals(p.commitGroupId())),
                        any(String.class),
                        any(Long.class)
                );

        // Verify that the transaction meta was updated.
        verify(txManager).updateTxMeta(eq(txId), any());
    }

    @Test
    void differentSnapshotsDoNotShareResolutionFuture() {
        UUID txId = UUID.randomUUID();
        ZonePartitionId group = new ZonePartitionId(1, 0);
        when(txMessageSender.resolveTxStateFromCommitPartition(any(), any(), anyLong()))
                .thenAnswer(invocation -> new CompletableFuture<>());
        CompletableFuture<TransactionMeta> early = resolver.resolveTxState(txStateResolutionParameters()
                .txId(txId).tableId(1).commitGroupId(group).readTimestamp(new HybridTimestamp(1000, 0)).build());
        CompletableFuture<TransactionMeta> late = resolver.resolveTxState(txStateResolutionParameters()
                .txId(txId).tableId(1).commitGroupId(group).readTimestamp(new HybridTimestamp(2000, 0)).build());
        org.junit.jupiter.api.Assertions.assertNotSame(early, late);
    }

    @Test
    void callerTimeoutDoesNotPoisonSameContextWaiter() {
        UUID txId = UUID.randomUUID();
        ZonePartitionId group = new ZonePartitionId(1, 0);
        CompletableFuture<org.apache.ignite.internal.tx.TransactionMeta> response = new CompletableFuture<>();
        when(txMessageSender.resolveTxStateFromCommitPartition(any(), any(), anyLong())).thenReturn(response);
        TxStateResolutionParameters parameters = txStateResolutionParameters()
                .txId(txId).tableId(1).commitGroupId(group).readTimestamp(new HybridTimestamp(1000, 0)).build();
        CompletableFuture<TransactionMeta> first = resolver.resolveTxState(parameters);
        CompletableFuture<TransactionMeta> second = resolver.resolveTxState(parameters);
        first.completeExceptionally(new java.util.concurrent.TimeoutException());
        org.junit.jupiter.api.Assertions.assertFalse(second.isDone());
        TxStateMeta committed = TxStateMeta.builder(TxState.COMMITTED).commitTimestamp(new HybridTimestamp(500, 0)).build();
        response.complete(committed);
        assertEquals(committed, second.join());
        verify(txMessageSender).resolveTxStateFromCommitPartition(any(), any(), anyLong());
    }
}
