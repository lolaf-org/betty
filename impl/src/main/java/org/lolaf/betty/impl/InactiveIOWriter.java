/*
 * Copyright © 2024-2026 Lolaf.org
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lolaf.betty.impl;

import lombok.RequiredArgsConstructor;
import org.lolaf.betty.api.io.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * The writer of a stopped session: every message fails.
 */
@RequiredArgsConstructor
final class InactiveIOWriter implements IOWriter {

    private final IOSession session;
    private final IOEventsListener ioEventsListener;
    private final IOBufferPool ioBufferPool;
    private final WriteCallbacks callbacks;

    @Override
    public ByteBuffer borrow(int capacity) {
        // we still allow to allocate bytes but this time not from the pool
        return ByteBuffer.allocate(capacity);
    }

    @Override
    public void unborrow(ByteBuffer borrowed) {
        // nothing to do
    }

    @Override
    public ByteBuffer allocate(int capacity) {
        // we still allow to allocate bytes but this time not from the pool
        return ByteBuffer.allocate(capacity);
    }

    @Override
    public void send(byte[] message) {
        ioEventsListener.onWriteFailure(session, ByteBuffer.wrap(message));
    }

    @Override
    public void send(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
        ioEventsListener.onWriteFailure(session, message.flip());
    }

    @Override
    public <C> CompletableFuture<C> send(ByteBuffer message, C messageSendingContext, boolean ioBufferPoolByteBuffer) {
        callbacks.releaseContext(messageSendingContext);
        return CompletableFuture.failedFuture(illegalStateCall());
    }

    @Override
    public <C> void send(ByteBuffer message, C messageSendingContext, MessageSentCallback<C> messageSentCallback, boolean ioBufferPoolByteBuffer) {
        failWrite(message.flip(), illegalStateCall(), messageSendingContext, messageSentCallback);
    }

    @Override
    public <C> void send(ByteBufferBuilder byteBufferBuilder, C messageSendingContext, MessageSentCallback<C> messageSentCallback) {
        ByteBuffer message = null;
        try {
            message = byteBufferBuilder.build();
            failWrite(message.flip(), illegalStateCall(), messageSendingContext, messageSentCallback);
        } catch (IOException ex) {
            failWrite(null, ex, messageSendingContext, messageSentCallback);
        } finally {
            if (message != null && byteBufferBuilder.isPooledByteBuffer()) {
                ioBufferPool.returnByteBuffer(message);
            }
        }
    }

    private IllegalStateException illegalStateCall() {
        return new IllegalStateException("IO session is inactive");
    }

    private <C> void failWrite(ByteBuffer message, Exception error, C messageSendingContext, MessageSentCallback<C> messageSentCallback) {
        try {
            messageSentCallback.onMessageWriteCallback(message, error, messageSendingContext);
        } finally {
            callbacks.releaseContext(messageSendingContext);
        }
    }
}
