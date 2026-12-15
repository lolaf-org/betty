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

import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.io.IOBufferPool;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOWriter;
import org.lolaf.betty.api.stats.IOStats;
import org.lolaf.ringos.idling.RetryStrategy;
import org.lolaf.ringos.rb.RingBuffer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * The writer of a started session: straight to the socket from its IO thread, through its queue from any other.
 */
@Slf4j
final class ActiveIOWriter implements IOWriter {

    private final IOSessionImpl session;
    private final IOEventsListener ioEventsListener;
    private final IOBufferPool ioBufferPool;
    private final WriteCallbacks callbacks;
    private final WriteWatermark writeWatermark;
    private final SessionQueue queue;
    private final RingBuffer<IOThreadRequest> ioThreadRequests;
    private final RetryStrategy retryStrategy;
    private final IOWriter inactiveIOWriter;
    private final boolean orderedWrites;
    private final RingBuffer.EventTranslatorFourArg<IOThreadRequest, ByteBuffer, MessageSentCallback<?>, Object, Boolean> translateSendWithCallback;
    private final RingBuffer.EventTranslatorFourArg<IOThreadRequest, ByteBuffer, CompletableFuture<?>, Object, Boolean> translateSendWithFuture;
    private final RingBuffer.EventTranslatorTwoArg<IOThreadRequest, ByteBuffer, Boolean> translateSend;
    private final RingBuffer.EventTranslatorThreeArg<IOThreadRequest, ByteBufferBuilder, MessageSentCallback<?>, Object> translateSendWithByteBufferBuilder;

    ActiveIOWriter(IOSessionImpl session, SessionQueue queue, WriteCallbacks callbacks, WriteWatermark writeWatermark,
                   IOWriter inactiveIOWriter, boolean orderedWrites) {
        this.session = session;
        this.ioEventsListener = session.getIoEventsListener();
        this.ioBufferPool = session.getIoBufferPool();
        this.callbacks = callbacks;
        this.writeWatermark = writeWatermark;
        this.queue = queue;
        this.ioThreadRequests = queue.getIoThreadRequests();
        this.retryStrategy = queue.getWritesRetryStrategy();
        this.inactiveIOWriter = inactiveIOWriter;
        this.orderedWrites = orderedWrites;
        this.translateSendWithCallback = this::translateSendWithCallback;
        this.translateSendWithFuture = this::translateSendWithFuture;
        this.translateSend = this::translateSend;
        this.translateSendWithByteBufferBuilder = this::translateSendByteBufferBuilder;
    }

    @Override
    public ByteBuffer borrow(int capacity) {
        return ioBufferPool.borrowByteBuffer(capacity);
    }

    @Override
    public void unborrow(ByteBuffer borrowed) {
        ioBufferPool.returnByteBuffer(borrowed);
    }

    @Override
    public ByteBuffer allocate(int capacity) {
        return ioBufferPool.newByteBuffer(capacity);
    }

    private void translateSend(IOThreadRequest wr, ByteBuffer byteBuffer, Boolean ioBufferPoolByteBuffer) {
        // io stats time not 100% accurate, but cannot give it in method call as translator would create a Long object
        wr.translate(byteBuffer, ioBufferPoolByteBuffer, session.getActiveIOStats().getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
    }

    private void translateSendByteBufferBuilder(IOThreadRequest wr, ByteBufferBuilder byteBufferBuilder, MessageSentCallback<?> messageSentCallback,
                                                Object messageSendingContext) {
        wr.translate(byteBufferBuilder, messageSentCallback, messageSendingContext, session.getActiveIOStats().getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
    }

    private void translateSendWithFuture(IOThreadRequest wr, ByteBuffer byteBuffer, CompletableFuture<?> writeFuture,
                                         Object messageSendingContext, Boolean ioBufferPoolByteBuffer) {
        wr.translate(byteBuffer, writeFuture, messageSendingContext, ioBufferPoolByteBuffer,
                session.getActiveIOStats().getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
    }

    private void translateSendWithCallback(IOThreadRequest wr, ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback,
                                           Object messageSendingContext, Boolean ioBufferPoolByteBuffer) {
        wr.translate(byteBuffer, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer,
                session.getActiveIOStats().getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
    }

    @Override
    public <C> CompletableFuture<C> send(ByteBuffer message, C messageSendingContext, boolean ioBufferPoolByteBuffer) {
        CompletableFuture<C> future = new CompletableFuture<>();
        if (session.isWithinIOThread()) {
            if (canWriteNow()) {
                queue.writeNow(message, null, messageSendingContext, future, ioBufferPoolByteBuffer);
                return future;
            }
            int enqueuedBytes = writeWatermark.onEnqueued(message);
            if (afterOffer(offerOrDrainAndRetry(translateSendWithFuture, message, future, messageSendingContext, ioBufferPoolByteBuffer), enqueuedBytes)) {
                return future;
            }
            callbacks.releaseContext(messageSendingContext);
            returnIfPooled(message, ioBufferPoolByteBuffer);
            return CompletableFuture.failedFuture(writeRingFull());
        }
        int enqueuedBytes = writeWatermark.onEnqueued(message);
        if (afterOffer(ioThreadRequests.offerRetrying(translateSendWithFuture, message, future, messageSendingContext, ioBufferPoolByteBuffer, retryStrategy), enqueuedBytes)) {
            return future;
        }
        return inactiveIOWriter.send(message, messageSendingContext, ioBufferPoolByteBuffer);
    }

    @Override
    public <C> void send(ByteBuffer message, C messageSendingContext, MessageSentCallback<C> messageSentCallback, boolean ioBufferPoolByteBuffer) {
        if (session.isWithinIOThread()) {
            if (canWriteNow()) {
                queue.writeNow(message, messageSentCallback, messageSendingContext, null, ioBufferPoolByteBuffer);
                return;
            }
            int enqueuedBytes = writeWatermark.onEnqueued(message);
            if (!afterOffer(offerOrDrainAndRetry(translateSendWithCallback, message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer), enqueuedBytes)) {
                callbacks.onFailed(writeRingFull(), null, messageSentCallback, messageSendingContext, message.flip());
                returnIfPooled(message, ioBufferPoolByteBuffer);
            }
            return;
        }
        int enqueuedBytes = writeWatermark.onEnqueued(message);
        if (!afterOffer(ioThreadRequests.offerRetrying(translateSendWithCallback, message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer, retryStrategy), enqueuedBytes)) {
            inactiveIOWriter.send(message, messageSendingContext, messageSentCallback, ioBufferPoolByteBuffer);
        }
    }

    @Override
    public void send(byte[] message) {
        send(ioBufferPool.borrowByteBuffer(message.length).put(message), true);
    }

    @Override
    public void send(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
        if (session.isWithinIOThread()) {
            if (canWriteNow()) {
                queue.writeNow(message, null, null, null, ioBufferPoolByteBuffer);
                return;
            }
            int enqueuedBytes = writeWatermark.onEnqueued(message);
            if (!afterOffer(offerOrDrainAndRetry(translateSend, message, ioBufferPoolByteBuffer), enqueuedBytes)) {
                ioEventsListener.onWriteFailure(session, message.flip());
                returnIfPooled(message, ioBufferPoolByteBuffer);
            }
            return;
        }
        int enqueuedBytes = writeWatermark.onEnqueued(message);
        if (!afterOffer(ioThreadRequests.offerRetrying(translateSend, message, ioBufferPoolByteBuffer, retryStrategy), enqueuedBytes)) {
            inactiveIOWriter.send(message, ioBufferPoolByteBuffer);
        }
    }

    @Override
    public <C> void send(ByteBufferBuilder byteBufferBuilder, C messageSendingContext, MessageSentCallback<C> messageSentCallback) {
        if (session.isWithinIOThread()) {
            if (canWriteNow()) {
                try {
                    queue.writeNow(byteBufferBuilder.build(), messageSentCallback, messageSendingContext, null, byteBufferBuilder.isPooledByteBuffer());
                } catch (IOException ex) {
                    // for byteBufferBuilder.build()
                    callbacks.onFailed(ex, null, messageSentCallback, messageSendingContext, null);
                }
                return;
            }
            int enqueuedBytes = writeWatermark.onEnqueued(byteBufferBuilder);
            if (afterOffer(offerOrDrainAndRetry(translateSendWithByteBufferBuilder, byteBufferBuilder, messageSentCallback, messageSendingContext), enqueuedBytes)) {
                notifyQueued(byteBufferBuilder);
            } else {
                callbacks.onFailed(writeRingFull(), null, messageSentCallback, messageSendingContext, null);
            }
            return;
        }
        // before the offer: the IO thread may release the builder before this thread asks for its size
        int enqueuedBytes = writeWatermark.onEnqueued(byteBufferBuilder);
        if (!afterOffer(ioThreadRequests.offerRetrying(translateSendWithByteBufferBuilder, byteBufferBuilder, messageSentCallback, messageSendingContext, retryStrategy), enqueuedBytes)) {
            inactiveIOWriter.send(byteBufferBuilder, messageSendingContext, messageSentCallback);
        }
    }

    private boolean canWriteNow() {
        // a paused session puts nothing on the socket: what it sends is queued, and leaves on resume
        return !orderedWrites && !session.isPaused() && queue.isPendingWriteFullyWritten();
    }

    private boolean afterOffer(boolean accepted, int enqueuedBytes) {
        if (accepted) {
            session.registerWriteOperationIfNeeded();
        } else {
            writeWatermark.onDequeued(enqueuedBytes);
        }
        return accepted;
    }

    private void returnIfPooled(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
        if (ioBufferPoolByteBuffer) {
            ioBufferPool.returnByteBuffer(message);
        }
    }

    private void notifyQueued(ByteBufferBuilder byteBufferBuilder) {
        try {
            byteBufferBuilder.onQueued();
        } catch (Exception ex) {
            log.warn("Failed to notify a queued ByteBufferBuilder on IO session {}", session.getId(), ex);
        }
    }

    private <A, B> boolean offerOrDrainAndRetry(RingBuffer.EventTranslatorTwoArg<IOThreadRequest, A, B> translator,
                                                A first, B second) {
        return ioThreadRequests.offer(translator, first, second)
                || (drainWriteQueue() && ioThreadRequests.offer(translator, first, second));
    }

    private <A, B, C> boolean offerOrDrainAndRetry(RingBuffer.EventTranslatorThreeArg<IOThreadRequest, A, B, C> translator,
                                                   A first, B second, C third) {
        return ioThreadRequests.offer(translator, first, second, third)
                || (drainWriteQueue() && ioThreadRequests.offer(translator, first, second, third));
    }

    private <A, B, C, D> boolean offerOrDrainAndRetry(RingBuffer.EventTranslatorFourArg<IOThreadRequest, A, B, C, D> translator,
                                                      A first, B second, C third, D fourth) {
        return ioThreadRequests.offer(translator, first, second, third, fourth)
                || (drainWriteQueue() && ioThreadRequests.offer(translator, first, second, third, fourth));
    }

    private boolean drainWriteQueue() {
        // a session not attached yet has no key to take its write interest
        if (session.isInsideWriteCycle() || session.isPaused() || !session.hasActiveSelectionKey()) {
            return false;
        }
        try {
            session.onOperationWrite();
            return true;
        } catch (IOException ex) {
            // the session is finished, but this is not where that is handled: let the send fail like any other and
            // leave the disconnection to the IO worker's own error path
            log.debug("Failed to drain the write queue of IO session {}: {}", session.getId(), ex.getMessage());
            return false;
        }
    }

    private IOException writeRingFull() {
        return new IOException("Cannot queue a write on IOSession " + session.getId() + ": the write ring is full and writing "
                + "what it holds did not free it, the peer is not reading");
    }
}
