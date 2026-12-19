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
import lombok.RequiredArgsConstructor;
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
import org.lolaf.ringos.threading.FastThreadLocal;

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
    private final SessionsWithQueuedWork.Entry queuedWorkEntry;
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
        this.writesRetryStrategy = new QueueRetryStrategy(session, this::onWritesQueueFull);
        this.tasksRetryStrategy = new QueueRetryStrategy(session, this::onTasksQueueFull);
        this.translateTask = IOThreadRequest::translate;
        this.localIOThreadRequest = new IOThreadRequest(0);
        this.localIOThreadWorkRequestConsumer = localIOThreadRequest::transferFromPoll;
        this.pendingWrite = new IOThreadRequest(0);
        this.queuedWorkEntry = new SessionsWithQueuedWork.Entry(session);
    }

    private static void discardRemaining(ByteBuffer bufferOut) {
        if (bufferOut != null) {
            bufferOut.position(bufferOut.limit());
        }
    }

    boolean offerTask(Runnable task, BiConsumer<Runnable, Exception> callback) {
        return ioThreadRequests.offerRetrying(translateTask, task, callback, tasksRetryStrategy);
    }

    /**
     * Has the IO thread handle what was just queued. A session no worker has, not started or moving, needs no signal:
     * the worker that takes it starts by writing what it has queued.
     */
    void signalIOThread() {
        IOWorkerImpl worker = session.getOwnerWorker();
        if (worker != null) {
            worker.signalQueuedWork(queuedWorkEntry);
        }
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
                session.resumeWriteWhenWritable();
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

    void processPendingRequests(CpuTimeStats cpuTimeStats) throws IOException {
        int maxWritableBytesCount = maxBytesCountPerWriteCycle;
        IOStats ioStats = session.getActiveIOStats();
        if (isPendingWriteNotFullyWritten()) {
            long startTime = ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
            long cpuTimeStart = cpuTimeStats.startWrite(startTime);
            maxWritableBytesCount -= resumePendingWrite(ioStats, startTime);
            cpuTimeStats.addWrite(cpuTimeStart, ioStats);
        }
        // nothing may be polled while a message is half out, whoever left it there: a request taken from the ring now
        // would put its bytes in the middle of that one
        while (canContinueProcessingIOThreadRequests(maxWritableBytesCount)
                && ioThreadRequests.poll(localIOThreadWorkRequestConsumer)) {
            if (localIOThreadRequest.isTask()) {
                runPolledTask(ioStats, cpuTimeStats);
            } else {
                maxWritableBytesCount -= writePolledMessage(ioStats, cpuTimeStats);
            }
        }
        updateWriteInterest(maxWritableBytesCount);
    }

    private int writePolledMessage(IOStats ioStats, CpuTimeStats cpuTimeStats) throws IOException {
        long startTime = ioStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
        long cpuTimeStart = cpuTimeStats.startWrite(startTime);
        int writtenBytes = localIOThreadRequest.isIOWriteOperation()
                ? processIOWriteOperationForRegularBuffer(ioStats, startTime)
                : processIOWriteOperationForByteBufferBuilder(ioStats, startTime);
        cpuTimeStats.addWrite(cpuTimeStart, ioStats);
        return writtenBytes;
    }

    private void runPolledTask(IOStats ioStats, CpuTimeStats cpuTimeStats) {
        long cpuTimeStart = cpuTimeStats.startTask(ioStats);
        executeTask(localIOThreadRequest.task, localIOThreadRequest.taskCallback);
        localIOThreadRequest.cleanIOThreadTask();
        cpuTimeStats.addTask(cpuTimeStart, ioStats);
    }

    private boolean canContinueProcessingIOThreadRequests(int maxWritableBytesCount) {
        return isPendingWriteFullyWritten() && maxWritableBytesCount >= 0;
    }

    private void updateWriteInterest(int maxWritableBytesCount) {
        SelectionKey selectionKey = session.getSelectionKey();
        // anything else left in the ring was queued since, and its sender signals it
        if (!canContinueProcessingIOThreadRequests(maxWritableBytesCount) && hasUnsentMessages()) {
            selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
        } else {
            selectionKey.interestOpsAnd(~SelectionKey.OP_WRITE);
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
                if (request.byteBuffer != null) {
                    request.byteBuffer.flip();
                }
                reportCancelled(request);
            }
        });
        ioThreadRequests.clear();
    }

    private void reportCancelled(IOThreadRequest threadRequest) {
        callbacks.onFailed(new EOFException("Cancelled socket write on IOSession " + session.getId() + " due to disconnection"),
                threadRequest.writeFuture, threadRequest.messageSentCallback, threadRequest.messageSendingContext, threadRequest.byteBuffer);
    }

    @RequiredArgsConstructor
    private static final class QueueRetryStrategy implements RetryStrategy {
        // one per thread, as ringos requires: a thread waits on one queue at a time, so it serves its sends and tasks alike
        private static final FastThreadLocal<BackoffIdleStrategy> WAIT_BACKOFF = FastThreadLocal.withInitial(BackoffIdleStrategy::new);

        private final IOSessionImpl session;
        private final Runnable onQueueFull;

        @Override
        public void reset() {
            WAIT_BACKOFF.get().reset();
            onQueueFull.run();
            IOThreadContext.onQueueWaitStart();
        }

        @Override
        public boolean awaitRetry() {
            WAIT_BACKOFF.get().idle();
            IOThreadContext.onQueueWaitRetry(session);
            return session.hasIOThreadLeft();
        }
    }
}
