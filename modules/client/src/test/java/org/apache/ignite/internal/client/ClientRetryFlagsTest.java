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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.netty.buffer.Unpooled;
import java.lang.reflect.Method;
import java.util.UUID;
import org.apache.ignite.internal.client.proto.ClientMessagePacker;
import org.apache.ignite.internal.client.proto.ClientMessageUnpacker;
import org.apache.ignite.internal.util.ExceptionUtils;
import org.apache.ignite.lang.ErrorGroups.Transactions;
import org.apache.ignite.tx.RetriableTransactionException;
import org.junit.jupiter.api.Test;

class ClientRetryFlagsTest {
    @Test
    void retryMarkerComesFromExplicitExtensionNotAlreadyFinishedErrorCode() throws Exception {
        assertFalse(ExceptionUtils.hasCause(decode(false), RetriableTransactionException.class));
        assertTrue(ExceptionUtils.hasCause(decode(true), RetriableTransactionException.class));
    }

    private Throwable decode(boolean retry) throws Exception {
        try (ClientMessagePacker packer = new ClientMessagePacker(Unpooled.buffer())) {
            packer.packUuid(UUID.randomUUID());
            packer.packInt(Transactions.TX_ALREADY_FINISHED_ERR);
            packer.packString("org.apache.ignite.tx.TransactionException");
            packer.packString("finished");
            packer.packNil();
            if (retry) {
                packer.packInt(1);
                packer.packString("flags");
                packer.packInt(1);
            } else {
                packer.packNil();
            }
            var buf = packer.getBuffer();
            buf.readInt();
            try (ClientMessageUnpacker unpacker = new ClientMessageUnpacker(buf.retainedSlice())) {
                Method read = TcpClientChannel.class.getDeclaredMethod("readError", ClientMessageUnpacker.class);
                read.setAccessible(true);
                return (Throwable) read.invoke(null, unpacker);
            }
        }
    }
}
