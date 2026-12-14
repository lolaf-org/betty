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

import lombok.AccessLevel;
import lombok.Getter;
import org.lolaf.betty.api.io.IOBufferPool;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOWriter.ByteBufferBuilder;
import org.lolaf.betty.api.io.IOWriter.MessageSentCallback;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.stats.IOStats;
import org.lolaf.ringos.idling.BackoffIdleStrategy;
import org.lolaf.ringos.idling.RetryStrategy;
import org.lolaf.ringos.rb.RingBuffer;
import org.lolaf.ringos.rb.RingBufferFactory;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * The messages and tasks other threads give to a session, and the write cycle in which its IO thread handles them.
 */
final class SessionQueue {

    private final IOSessionImpl session;
    private final IOEventsListener ioEventsListener;
    private final IOBufferPool ioBufferPool;
    private final WriteCallbacks callbacks;
    private final WriteWatermark writeWatermark;
    private final int maxBytesCountPerWriteCycle;
    @Getter(AccessLevel.PACKAGE)
    private final RingBuffer<IOThreadRequest> ioThreadRequests;
    @Getter(AccessLevel.PACKAGE)
    private final RetryStrategy writesRetryStrategy;
    private final RetryStrategy tasksRetryStrategy;
    private final RingBuffer.EventTranslatorTwoArg<IOThreadRequest, Runnable, BiConsumer<Runnable, Exception>> translateTask;
    private final IOThreadRequest localIOThreadRequest;
    private final Consumer<IOThreadRequest> localIOThreadWorkRequestConsumer;
    // the message being written, kept while the socket has not taken all of it
    private final IOThreadRequest pendingWrite;
    private volatile boolean writesQueueFull;
    private volatile boolean tasksQueueFull;

    SessionQueue(IOSessionImpl session, IOSettings ioSettings, WriteCallbacks callbacks, WriteWatermark writeWatermark) {
        this.session = session;
        this.ioEventsListener = session.getIoEventsListener();
        this.ioBufferPool = session.getIoBufferPool();
        this.callbacks = callbacks;
        this.writeWatermark = writeWatermark;
        this.maxBytesCountPerWriteCycle = ioSettings.getMaxBytesCountPerWriteCycle();
        // ordered writes make the IO thread queue its own messages, and so a producer of the ring on top of whichever
        // application threads write to the session
        this.ioThreadRequests = RingBufferFactory.build(ioSettings.isMultiThreadedWriteAPICalls() || ioSettings.isOrderedWrites()
                ? RingBufferFactory.AccessType.SINGLE_CONSUMER_MULTI_PRODUCER
                : RingBufferFactory.AccessType.SINGLE_CONSUMER_SINGLE_PRODUCER, ioSettings.getTasksRingBufferSize(), IOThreadRequest::new);
        this.writesRetryStrategy = getRetryStrategy(this::onWritesQueueFull);
        this.tasksRetryStrategy = getRetryStrategy(this::onTasksQueueFull);
        this.translateTask = IOThreadRequest::translate;
        this.localIOThreadRequest = new IOThreadRequest(0);
        this.localIOThreadWorkRequestConsumer = localIOThreadRequest::transferFromPoll;
        this.pendingWrite = new IOThreadRequest(0);
    }

    private static void discardRemaining(ByteBuffer bufferOut) {
        if (bufferOut != null) {
            bufferOut.position(bufferOut.limit());
        }
    }

    private RetryStrategy getRetryStrategy(Runnable onQueueFull) {
        return new RetryStrategy() {
            private final BackoffIdleStrategy idleStrategy = new BackoffIdleStrategy();

            @Override
            public void reset() {
                idleStrategy.reset();
                onQueueFull.run();
            }

            @Override
            public boolean awaitRetry() {
                idleStrategy.idle();
                return session.hasIOThreadLeft();
            }
        };
    }

    boolean offerTask(Runnable task, BiConsumer<Runnable, Exception> callback) {
        return ioThreadRequests.offerRetrying(translateTask, task, callback, tasksRetryStrategy);
    }

    int getSize() {
        return ioThreadRequests.getSize();
    }

    private void onWritesQueueFull() {
        // written once per collection at most: the IO thread reads fields beside it
        if (!writesQueueFull) {
            writesQueueFull = true;
        }
    }

    private void onTasksQueueFull() {
        if (!tasksQueueFull) {
            tasksQueueFull = true;
        }
    }

    boolean getAndClearWritesQueueFull() {
        if (!writesQueueFull) {
            // not cleared: it may have been raised since it was read
            return false;
        }
        writesQueueFull = false;
        return true;
    }

    boolean getAndClearTasksQueueFull() {
        if (!tasksQueueFull) {
            // not cleared: it may have been raised since it was read
            return false;
        }
        tasksQueueFull = false;
        return true;
    }

    boolean hasQueuedTask() {
        AtomicBoolean taskFound = new AtomicBoolean();
        ioThreadRequests.forEach(request -> {
            if (request.isTask()) {
                taskFound.set(true);
            }
        });
        return taskFound.get();
    }

    boolean hasUnsentMessages() {
        // an empty ring is not the end of the writing: the last message can be half out, held as the pending write
        return ioThreadRequests.isNotEmpty() || isPendingWriteNotFullyWritten();
    }

    int pendingWriteRemaining() {
        ByteBuffer pendingWritesOut = pendingWrite.byteBuffer;
        return pendingWritesOut == null ? 0 : pendingWritesOut.remaining();
    }

    private boolean isFullyWritten(ByteBuffer bufferOut) {
        return !bufferOut.hasRemaining() && !session.hasUnflushedWrite();
    }

    private boolean isPendingWriteNotFullyWritten() {
        ByteBuffer pendingWritesOut = pendingWrite.byteBuffer;
        return pendingWritesOut != null && !isFullyWritten(pendingWritesOut);
    }

    boolean isPendingWriteFullyWritten() {
        return !isPendingWriteNotFullyWritten();
    }

    void writeNow(ByteBuffer message, MessageSentCallback<?> messageSentCallback, Object messageSendingContext,
                  CompletableFuture<?> writeFuture, boolean ioBufferPoolByteBuffer) {
        int bytesToEnqueue = message.position();
        IOStats ioStats = session.getActiveIOStats();
        pendingWrite.translate(message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer, writeFuture,
                ioStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE), bytesToEnqueue);

        writeWatermark.onEnqueued(message);
        try {
            writeBufferOut(pendingWrite, false, ioStats, ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
        } catch (IOException ex) {
            // writeBufferOut has told the caller already: send() is not declared to throw, so unlike the write
            // cycle this one has nowhere to rethrow it to, and the cleanup below is the whole of what is left
        } finally {
            if (!isFullyWritten(message)) {
                session.registerWriteOperationIfNeeded();
            } else {
                if (ioBufferPoolByteBuffer) {
                    ioBufferPool.returnByteBuffer(message);
                }
                // only if a send from the callback has not already made the slot its own
                if (pendingWrite.byteBuffer == message) {
                    pendingWrite.cleanRegularIOWriteOperation();
                }
            }
        }
    }

    void processPendingRequests() throws IOException {
        int maxWritableBytesCount = maxBytesCountPerWriteCycle;
        IOStats ioStats = session.getActiveIOStats();
        if (isPendingWriteNotFullyWritten()) {
            maxWritableBytesCount -= resumePendingWrite(ioStats, ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
        }
        // nothing may be polled while a message is half out, whoever left it there: a request taken from the ring now
        // would put its bytes in the middle of that one
        while (canContinueProcessingIOThreadRequests(maxWritableBytesCount)
                && ioThreadRequests.poll(localIOThreadWorkRequestConsumer)) {
            if (localIOThreadRequest.isIOWriteOperation()) {
                maxWritableBytesCount -= processIOWriteOperationForRegularBuffer(ioStats, ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
            } else if (localIOThreadRequest.isIOWriteOperationWithByteBufferBuilder()) {
                maxWritableBytesCount -= processIOWriteOperationForByteBufferBuilder(ioStats, ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
            } else {
                executeTask(localIOThreadRequest.task, localIOThreadRequest.taskCallback);
                localIOThreadRequest.cleanIOThreadTask();
            }
        }
        clearWriteInterestUnlessRequeued();
    }

    void processPendingRequestsWithStats(CpuTimeStats cpuTimeStats) throws IOException {
        int maxWritableBytesCount = maxBytesCountPerWriteCycle;
        IOStats ioStats = session.getActiveIOStats();
        if (isPendingWriteNotFullyWritten()) {
            long resumeStartTime = ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
            long cpuTimeStart = session.cpuTimeInNanos(resumeStartTime);
            maxWritableBytesCount -= resumePendingWrite(ioStats, resumeStartTime);
            cpuTimeStats.writeCpuTimeInNanos += session.cpuTimeInNanos(ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
        }
        while (canContinueProcessingIOThreadRequests(maxWritableBytesCount)
                && ioThreadRequests.poll(localIOThreadWorkRequestConsumer)) {
            if (localIOThreadRequest.isIOWriteOperation()) {
                long startTime = ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
                long cpuTimeStart = session.cpuTimeInNanos(startTime);
                maxWritableBytesCount -= processIOWriteOperationForRegularBuffer(ioStats, startTime);
                cpuTimeStats.writeCpuTimeInNanos += session.cpuTimeInNanos(ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
            } else if (localIOThreadRequest.isIOWriteOperationWithByteBufferBuilder()) {
                long startTime = ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
                long cpuTimeStart = session.cpuTimeInNanos(startTime);
                maxWritableBytesCount -= processIOWriteOperationForByteBufferBuilder(ioStats, startTime);
                cpuTimeStats.writeCpuTimeInNanos += session.cpuTimeInNanos(ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
            } else {
                long cpuTimeStart = session.cpuTimeInNanos(ioStats.getTimeInNanos(IOStats.Operation.IO_THREAD_TASK));
                executeTask(localIOThreadRequest.task, localIOThreadRequest.taskCallback);
                localIOThreadRequest.cleanIOThreadTask();
                cpuTimeStats.tasksCpuTimeInNanos += session.cpuTimeInNanos(ioStats.getTimeInNanos(IOStats.Operation.IO_THREAD_TASK)) - cpuTimeStart;
            }
        }
        clearWriteInterestUnlessRequeued();
    }

    private boolean canContinueProcessingIOThreadRequests(int maxWritableBytesCount) {
        return isPendingWriteFullyWritten() && maxWritableBytesCount >= 0;
    }

    private void clearWriteInterestUnlessRequeued() {
        SelectionKey selectionKey = session.getSelectionKey();
        selectionKey.interestOpsAnd(~SelectionKey.OP_WRITE);
        if (hasUnsentMessages()) {
            selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
        }
    }

    private int processIOWriteOperationForByteBufferBuilder(IOStats ioStats, long localWriteStartTimeInNanos) throws IOException {
        ByteBufferBuilder bbb = localIOThreadRequest.byteBufferBuilder;
        ByteBuffer bufferOut = null;
        try {
            localIOThreadRequest.watermarkEnqueuedBytes = bbb.getEstimatedByteBufferSize();
            bufferOut = build(bbb);
            // from here the built buffer is the write, so a partial one resumes as an ordinary buffer
            localIOThreadRequest.byteBuffer = bufferOut;
            localIOThreadRequest.ioBufferPoolByteBuffer = bbb.isPooledByteBuffer();
            return writeBufferOut(localIOThreadRequest, false, ioStats, localWriteStartTimeInNanos);
        } finally {
            localIOThreadRequest.byteBufferBuilder = null;
            if (bufferOut != null && !isFullyWritten(bufferOut)) {
                pendingWrite.transferFromPoll(localIOThreadRequest);
            } else {
                if (bufferOut != null && bbb.isPooledByteBuffer()) {
                    ioBufferPool.returnByteBuffer(bufferOut);
                }
                localIOThreadRequest.cleanRegularIOWriteOperation();
                localIOThreadRequest.cleanByteBufferBuilderIOWriteOperation();
            }
        }
    }

    private int processIOWriteOperationForRegularBuffer(IOStats ioStats, long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = localIOThreadRequest.byteBuffer;
        try {
            localIOThreadRequest.watermarkEnqueuedBytes = bufferOut.position();
            return writeBufferOut(localIOThreadRequest, false, ioStats, localWriteStartTime);
        } finally {
            if (!isFullyWritten(bufferOut)) {
                pendingWrite.transferFromPoll(localIOThreadRequest);
            } else {
                if (localIOThreadRequest.ioBufferPoolByteBuffer) {
                    ioBufferPool.returnByteBuffer(bufferOut);
                }
                localIOThreadRequest.cleanRegularIOWriteOperation();
            }
        }
    }

    private int resumePendingWrite(IOStats ioStats, long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = pendingWrite.byteBuffer;
        // read before the write: its own callback can hand the slot to another message
        boolean pooledBuffer = pendingWrite.ioBufferPoolByteBuffer;
        try {
            return writeBufferOut(pendingWrite, true, ioStats, localWriteStartTime);
        } finally {
            if (isFullyWritten(bufferOut)) {
                if (pooledBuffer) {
                    ioBufferPool.returnByteBuffer(bufferOut);
                }
                if (pendingWrite.byteBuffer == bufferOut) {
                    pendingWrite.cleanRegularIOWriteOperation();
                }
            }
        }
    }

    private ByteBuffer build(ByteBufferBuilder byteBufferBuilder) throws IOException {
        try {
            return byteBufferBuilder.build();
        } catch (IOException ex) {
            reportWriteFailure(localIOThreadRequest, ex);
            throw ex;
        }
    }

    private int writeBufferOut(IOThreadRequest request, boolean resuming, IOStats ioStats, long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = request.byteBuffer;
        int consumedBefore = resuming ? bufferOut.position() : 0;
        int bytesWritten;
        try {
            bytesWritten = resuming ? session.continueWriteToSocket(bufferOut) : session.writeToSocket(bufferOut);
        } catch (IOException ex) {
            session.discardUnflushedWrite();
            reportWriteFailure(request, ex);
            throw ex;
        }
        ioStats.onSocketWrite(session, bytesWritten, localWriteStartTime);
        boolean complete = isFullyWritten(bufferOut);
        if (writeWatermark.isEnabled()) {
            int consumed = bufferOut.position() - consumedBefore;
            // a builder's estimate is what was counted in, and it is not always what it built: settle the difference
            // on the last write, or the in-flight count drifts by that much per message
            writeWatermark.onDequeued(complete ? consumed + request.watermarkEnqueuedBytes - bufferOut.limit() : consumed);
        }
        if (complete) {
            callbacks.onSent(request.messageSentCallback,
                    request.messageSendingContext,
                    bufferOut,
                    request.writeFuture,
                    request.localSendTimeInNanos);
        }
        return bytesWritten;
    }

    void executeTask(Runnable task, BiConsumer<Runnable, Exception> taskCallback) {
        try {
            ioEventsListener.onTask(session, task, taskCallback);
        } catch (Exception ex) {
            taskCallback.accept(task, ex);
        }
    }

    private void reportWriteFailure(IOThreadRequest request, IOException ex) {
        callbacks.onFailed(ex, request.writeFuture, request.messageSentCallback,
                request.messageSendingContext, request.byteBuffer);
        discardRemaining(request.byteBuffer);
    }

    void cancelAll() {
        if (isPendingWriteNotFullyWritten()) {
            reportCancelled(pendingWrite);
            pendingWrite.cleanRegularIOWriteOperation();
        }
        ioThreadRequests.forEach(request -> {
            if (request.isTask()) {
                request.taskCallback.accept(request.task, new EOFException("Cancelled task " + request.task.getClass().getName() + " on IOSession " + session.getId() + " due to disconnection"));
            } else {
                reportCancelled(request);
            }
        });
        ioThreadRequests.clear();
    }

    private void reportCancelled(IOThreadRequest threadRequest) {
        callbacks.onFailed(new EOFException("Cancelled socket write on IOSession " + session.getId() + " due to disconnection"),
                threadRequest.writeFuture, threadRequest.messageSentCallback, threadRequest.messageSendingContext, threadRequest.byteBuffer);
    }
}
