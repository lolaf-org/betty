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
import lombok.Setter;
import lombok.ToString;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.BaseBuilder;
import org.lolaf.betty.api.RemoteSessionsFilter;
import org.lolaf.betty.api.io.*;
import org.lolaf.betty.api.settings.IOBufferPoolSettings;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.stats.IOStats;
import org.lolaf.ringos.Deadline;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;

@Slf4j
@ToString(onlyExplicitlyIncluded = true)
class IOSessionImpl implements IOSession {

    /**
     * Stands for the IO thread until the session is attached: never started, so never the current thread and never alive.
     */
    private static final Thread NO_IO_THREAD = new Thread(() -> {
    }, "no-io-thread");
    /**
     * The least {@link #stop} waits for the IO thread to disconnect, even past its deadline: a free IO thread needs a
     * moment to run the disconnection.
     */
    private static final Duration MIN_WAIT_FOR_DISCONNECTION = Duration.ofMillis(100);
    /**
     * The most {@link #stop} waits for the IO thread to disconnect, whatever its deadline: an unlimited one would hang
     * on an IO thread stuck in application code.
     */
    private static final Duration MAX_WAIT_FOR_DISCONNECTION = Duration.ofSeconds(30);

    private static final BiConsumer<Runnable, Exception> DEFAULT_TASK_CALLBACK = (t, e) -> {
        if (e != null) {
            log.error("Failed to execute task", e);
        }
    };
    @Getter(AccessLevel.PACKAGE)
    private final SocketChannel socket;
    @Getter
    private final IOEventsListener ioEventsListener;
    @Getter
    private final InetSocketAddress socketAddress;
    @Getter
    private final IOBufferPool ioBufferPool;
    private final boolean sharedIOBufferPool;
    @Getter(AccessLevel.PACKAGE)
    private final RemoteSessionsFilter remoteSessionsFilter;
    @Getter(AccessLevel.PACKAGE)
    private final SessionQueue queue;
    @Getter(AccessLevel.PACKAGE)
    private final AtomicBoolean started;
    @Getter(AccessLevel.PACKAGE)
    private final ReadBufferAllocator readBufferAllocator;
    @Getter(AccessLevel.PACKAGE)
    private final int maxReadBufferSize;
    @Getter(AccessLevel.PACKAGE)
    private final boolean trackReceiveTime;
    private final SessionTags tags;
    private final IOStats ioStats;
    private final ActiveCpuTimeStats activeCpuTimeStats;
    private final IOWriter inactiveIOWriter;
    private final CompletableFuture<Void> disconnected;
    private final CompletionStage<Void> whenDisconnected;
    private volatile ConnectionState connectionState;
    @Getter(AccessLevel.PACKAGE)
    private boolean insideWriteCycle;
    @Getter(AccessLevel.PACKAGE)
    private Thread ioWorkerThread;
    @Getter(AccessLevel.PACKAGE)
    private IOStats activeIOStats;
    @Getter
    @Setter
    @ToString.Include
    private String id;
    @Getter(AccessLevel.PACKAGE)
    private volatile SelectionKey selectionKey;
    @Getter(AccessLevel.PACKAGE)
    @Setter(AccessLevel.PACKAGE)
    private ByteBuffer readBuffer;
    private Object attachment;
    private IOWriter ioWriter;
    // the worker taking it, from its detachment to its attachment; read only by the worker it leaves
    private IOWorkerImpl movingTo;
    private CpuTimeStats cpuTimeStats;
    private volatile boolean processingReadOperation;
    private boolean disconnectionAfterRead;
    // what was last asked, which the IO thread copies to the plain field the writes read
    private volatile boolean pauseRequested;
    @Getter(AccessLevel.PACKAGE)
    private boolean paused;
    @Getter(AccessLevel.PACKAGE)
    private volatile IOWorkerImpl ownerWorker;

    public IOSessionImpl(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder, IOSettings ioSettings, RemoteSessionsFilter remoteSessionsFilter,
                         IOBufferPool sharedIOBufferPool) {
        checkReadBufferSizes(ioSettings);
        this.socket = socket;
        this.ioEventsListener = baseBuilder.getIoEventsListener();
        this.socketAddress = (InetSocketAddress) socket.socket().getRemoteSocketAddress();
        IOBufferPoolSettings.MultiThreadingAccessMode poolMultiThreadingMode = ioSettings.isMultiThreadedWriteAPICalls()
                ? IOBufferPoolSettings.MultiThreadingAccessMode.MULTIPLE_BORROWER_THREADS
                : IOBufferPoolSettings.MultiThreadingAccessMode.ONE_BORROWER_THREAD;
        ioSettings = ioSettings.toBuilder().writeIoBufferPoolSettings(ioSettings.getWriteIoBufferPoolSettings().toBuilder()
                .multiThreadingAccessMode(poolMultiThreadingMode).build()).build();
        this.disconnected = new CompletableFuture<>();
        this.whenDisconnected = disconnected.minimalCompletionStage();
        this.ioBufferPool = sharedIOBufferPool != null ? sharedIOBufferPool : ioSettings.getWriteIoBufferPoolSettings().newInstance();
        this.sharedIOBufferPool = sharedIOBufferPool != null;
        this.readBufferAllocator = new ReadBufferAllocator(this, ioSettings);
        this.readBuffer = readBufferAllocator.allocate(ioSettings.getReadBufferSize());
        this.maxReadBufferSize = ioSettings.getMaxReadBufferSize();
        this.started = new AtomicBoolean(false);
        this.connectionState = ConnectionState.NOT_CONNECTED;
        this.ioWorkerThread = NO_IO_THREAD;
        ioSettings.getSocketOptions().forEach((so, val) -> {
            try {
                socket.setOption(so, val);
            } catch (IOException e) {
                log.error("Failed to set socket option {}", so, e);
            }
        });
        this.id = clientSession ? baseBuilder.getId() : baseBuilder.getId() + ":" + socketAddress;
        this.remoteSessionsFilter = remoteSessionsFilter;
        WriteCallbacks callbacks = new WriteCallbacks(this, ioEventsListener);
        WriteWatermark writeWatermark = new WriteWatermark(ioSettings, this, ioEventsListener);
        this.queue = new SessionQueue(this, ioSettings, callbacks, writeWatermark);
        this.inactiveIOWriter = new InactiveIOWriter(this, ioEventsListener, ioBufferPool, callbacks);
        this.ioWriter = new ActiveIOWriter(this, queue, callbacks, writeWatermark, inactiveIOWriter, ioSettings.isOrderedWrites());
        IOStats localIOStats = baseBuilder.getIoStatsProvider().get(this);
        this.ioStats = localIOStats instanceof IOStats.VoidStats ? localIOStats : new FailSafeIOStats(localIOStats);
        this.activeIOStats = ioStats.enabledByDefault() ? ioStats : IOStats.VoidStats.getInstance();
        this.trackReceiveTime = ioSettings.isTrackReceiveTime();
        this.tags = new SessionTags();
        this.activeCpuTimeStats = new ActiveCpuTimeStats();
        this.cpuTimeStats = InactiveCpuTimeStats.INSTANCE;
    }

    static void checkReadBufferSizes(IOSettings ioSettings) {
        if (ioSettings.getMaxReadBufferSize() < ioSettings.getReadBufferSize()) {
            throw new IllegalArgumentException("maxReadBufferSize " + ioSettings.getMaxReadBufferSize()
                    + " is smaller than readBufferSize " + ioSettings.getReadBufferSize());
        }
    }

    boolean hasIOThreadLeft() {
        return connectionState != ConnectionState.DISCONNECTED && ioWorkerThread.isAlive();
    }

    boolean getAndClearWritesQueueFull() {
        return queue.getAndClearWritesQueueFull();
    }

    boolean getAndClearTasksQueueFull() {
        return queue.getAndClearTasksQueueFull();
    }

    void toggleIoStats(boolean enable) {
        this.activeIOStats = enable ? ioStats : IOStats.VoidStats.getInstance();
    }

    void toggleIOBufferPoolStats(boolean enable) {
        if (!sharedIOBufferPool) {
            ioBufferPool.toggleIOBufferPoolStats(enable);
        }
    }

    void onIOWorkerStatsEnabled(boolean enabled, boolean loadMeasured) {
        activeCpuTimeStats.reset(loadMeasured);
        cpuTimeStats = enabled ? activeCpuTimeStats : InactiveCpuTimeStats.INSTANCE;
    }

    ActiveCpuTimeStats onIOWorkerStats(ActiveCpuTimeStats transferTo) {
        activeCpuTimeStats.transferTo(transferTo);
        return transferTo;
    }

    @Override
    public void disableStats() {
        activeIOStats = IOStats.VoidStats.getInstance();
    }

    @Override
    public boolean isIOThread(Thread thread) {
        return thread == ioWorkerThread;
    }

    @Override
    public boolean isWithinIOThread() {
        return Thread.currentThread() == ioWorkerThread;
    }

    @Override
    public void pause(Deadline flushAllReadsAndWritesDeadline) {
        paused = true;
        if (!flushAllReadsAndWritesDeadline.isImmediate()) {
            waitForAllMessagesRead(flushAllReadsAndWritesDeadline.fromRemainingTime(0.5));
            waitForAllMessagesSent(flushAllReadsAndWritesDeadline);
        }
        pauseRequested = true;
        applyPauseRequestOnIOThread();
    }

    @Override
    public void resume() {
        pauseRequested = false;
        applyPauseRequestOnIOThread();
    }

    private void applyPauseRequestOnIOThread() {
        if (isWithinIOThread()) {
            applyPauseRequest();
            return;
        }
        // read after the request is written: a worker taking the session from here on sees the request
        if (selectionKey == null) {
            return;
        }
        // not the session's queue: it can be full, and that of a paused session only empties once resumed
        CountDownLatch applied = new CountDownLatch(1);
        if (!ownerWorker.submitPauseRequest(this, applied)) {
            return;
        }
        // two IO threads each waiting for the other to pause or resume one of its sessions would never wake up
        if (IOThreadContext.isIOThread()) {
            return;
        }
        try {
            applied.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * IO thread only.
     */
    void applyPauseRequest() {
        paused = pauseRequested;
        try {
            if (!paused) {
                selectionKey.interestOps(SelectionKey.OP_READ | SelectionKey.OP_WRITE);
                return;
            }
            selectionKey.interestOps(0);
            // looked for after the interest is cleared, or a task queued in between would wait for the resume
            if (queue.hasQueuedTask()) {
                selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
            }
        } catch (CancelledKeyException ex) {
            log.debug("IOSession {} is disconnected, or moving and then its new IO worker applies the request", id);
        }
    }

    boolean isOnSelector(Selector selector) {
        return hasActiveSelectionKey() && selectionKey.selector() == selector;
    }

    boolean isConnectionAllowed() {
        return remoteSessionsFilter.allow(socketAddress, null);
    }

    boolean start(IOWorkerImpl ioWorker) throws IOException {
        started.set(true);
        if (!isConnectionAllowed()) {
            return false;
        }
        prepareForIO(ioWorker);
        notifyConnected();
        return true;
    }

    /**
     * Everything {@link #start} does to make the session able to do I/O, short of declaring it usable: the selection
     * key exists once this returns, so the session is receiving readiness events.
     */
    void prepareForIO(IOWorkerImpl ioWorker) throws IOException {
        if (!sharedIOBufferPool) {
            ioBufferPool.start(this);
        }
        attachToIOWorker(ioWorker);
    }

    void notifyConnected() {
        connectionState = ConnectionState.CONNECTED;
        this.ioEventsListener.onConnected(this);
        this.activeIOStats.onSessionOpened(this);
    }

    void setInterestOps(int interestOps) {
        selectionKey.interestOps(interestOps);
    }

    void detachFromIOWorker() {
        if (hasActiveSelectionKey()) {
            selectionKey.cancel();
        }
    }

    /**
     * From here on the session belongs to the target's IO thread: the one it leaves would otherwise keep writing to it
     * while the target does.
     */
    void onDetached(IOWorkerImpl target) {
        this.movingTo = target;
        this.ioWorkerThread = target.getIoWorkerThread();
    }

    /**
     * @return false when the session is not moving, or the worker taking it is stopping
     */
    boolean submitDisconnectionToNextWorker(CountDownLatch disconnection) {
        return movingTo != null && movingTo.submitDisconnection(this, disconnection);
    }

    void attachToIOWorker(IOWorkerImpl ioWorker) throws IOException {
        this.ownerWorker = ioWorker;
        this.movingTo = null;
        this.ioWorkerThread = ioWorker.getIoWorkerThread();
        this.selectionKey = socket.register(ioWorker.getSelector(), 0, this);
        applyPauseRequest();
    }

    /**
     * Called on the new IO thread once a migration has registered the session there.
     */
    void onAttached() {
        // nothing by default
    }

    @Override
    public NetworkChannel getNetworkChannel() {
        return socket;
    }

    @Override
    public void addTag(IOSessionTag tag) {
        tags.add(tag);
    }

    @Override
    public void removeTag(IOSessionTag tag) {
        tags.remove(tag);
    }

    @Override
    public boolean matchesTag(IOSessionTag tag) {
        return tags.matches(tag);
    }

    @Override
    public boolean matchesTags(IOSessionTag... tags) {
        return this.tags.matchesAll(tags);
    }

    @Override
    public <T> T getAttachment() {
        return (T) attachment;
    }

    @Override
    public void setAttachment(Object attachment) {
        this.attachment = attachment;
    }

    @Override
    public CompletionStage<Void> stop(Deadline flushOutgoingMessagesDeadline) {
        if (started.getAndSet(false)) {
            // immediately stop reads
            if (hasActiveSelectionKey()) {
                selectionKey.interestOpsAnd(~SelectionKey.OP_READ);
            }
            ioEventsListener.onShutdown(this);
            ioWriter = inactiveIOWriter;
            if (!flushOutgoingMessagesDeadline.isImmediate() && !isWithinIOThread()) {
                waitForAllMessagesRead(flushOutgoingMessagesDeadline.fromRemainingTime(0.5));
                waitForAllMessagesSent(flushOutgoingMessagesDeadline);
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
                // unfortunately we have to wait for OS to flush last message IO even if queue is empty
            }
            disconnectOnIOThread(flushOutgoingMessagesDeadline);
            // volatile and written after the worker: reading it first shows the one a migration has just set
            if (selectionKey != null) {
                ownerWorker.onSessionStopped(this);
            }
            tags.clear();
        }
        return whenDisconnected;
    }

    protected boolean hasActiveSelectionKey() {
        return selectionKey != null && selectionKey.isValid();
    }

    private void disconnectOnIOThread(Deadline stopDeadline) {
        // the listener is still handling what it read: closing now would call onDisconnected from inside its onRead
        // and release buffers it may still be using
        if (processingReadOperation && isWithinIOThread()) {
            disconnectionAfterRead = true;
            return;
        }
        if (isWithinIOThread()) {
            disconnect();
            return;
        }
        CountDownLatch disconnection = new CountDownLatch(1);
        if (ownerWorker == null || !ownerWorker.submitDisconnection(this, disconnection)) {
            queueDisconnection(disconnection);
        }
        // two IO threads each waiting for the other to disconnect one of its sessions would never wake up
        if (IOThreadContext.isIOThread()) {
            return;
        }
        Duration wait = stopDeadline.getRemainingTime();
        if (wait.compareTo(MIN_WAIT_FOR_DISCONNECTION) < 0) {
            wait = MIN_WAIT_FOR_DISCONNECTION;
        } else if (wait.compareTo(MAX_WAIT_FOR_DISCONNECTION) > 0) {
            wait = MAX_WAIT_FOR_DISCONNECTION;
        }
        try {
            if (!disconnection.await(wait.toNanos(), TimeUnit.NANOSECONDS)) {
                log.error("IOSession {} not disconnected within {} ms, its IO thread {} is busy or stuck, the session stays open"
                        + " until it runs the disconnection", id, wait.toMillis(), ioWorkerThread.getName());
            }
        } catch (InterruptedException e) {
            // the disconnection stays queued and the IO thread still runs it
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Runs {@link #stop}'s disconnection from the worker's command queue, which runs whatever the socket's state, unlike
     * the session's own queue: writes what the socket still takes, then disconnects, abandoning the rest. IO thread only.
     */
    void flushThenDisconnect(CountDownLatch disconnection) {
        try {
            while (connectionState != ConnectionState.DISCONNECTED && queue.hasUnsentMessages()) {
                int queued = queue.getSize();
                int halfOut = queue.pendingWriteRemaining();
                onOperationWrite();
                if (queue.getSize() >= queued && queue.pendingWriteRemaining() >= halfOut) {
                    break;
                }
            }
        } catch (IOException e) {
            log.info("IOSession {} failed to write before its disconnection", id, e);
        } finally {
            disconnect();
            disconnection.countDown();
        }
    }

    /**
     * The disconnection queued behind the session's writes: the fallback when the worker cannot take the command, and
     * the one way that follows the session through a migration. Never run in place, even from the IO thread the
     * session last had: a migrating session belongs to the worker it is moving to.
     */
    void queueDisconnection(CountDownLatch disconnection) {
        enqueueTask(() -> {
            try {
                disconnect();
            } finally {
                disconnection.countDown();
            }
        }, (task, error) -> {
            if (connectionState != ConnectionState.DISCONNECTED) {
                log.error("IOSession {} has no IO thread left, it will not be disconnected", id);
                disconnected.completeExceptionally(new IllegalStateException("IOSession " + id
                        + " has no IO thread left: it was not disconnected, and none of its callbacks runs again"));
            }
            disconnection.countDown();
        });
    }

    @Override
    public boolean isStarted() {
        return started.get();
    }

    @Override
    public CompletionStage<Void> whenDisconnected() {
        return whenDisconnected;
    }

    @Override
    public boolean isConnected() {
        return connectionState == ConnectionState.CONNECTED;
    }

    @Override
    public ByteBuffer borrow(int capacity) {
        return ioWriter.borrow(capacity);
    }

    @Override
    public void unborrow(ByteBuffer borrowed) {
        ioWriter.unborrow(borrowed);
    }

    @Override
    public ByteBuffer allocate(int capacity) {
        return ioWriter.allocate(capacity);
    }

    @Override
    public <C> CompletableFuture<C> send(ByteBuffer message, C messageSendingContext, boolean ioBufferPoolByteBuffer) {
        return ioWriter.send(message, messageSendingContext, ioBufferPoolByteBuffer);
    }

    @Override
    public <C> void send(ByteBuffer message, C messageSendingContext, MessageSentCallback<C> messageSentCallback, boolean ioBufferPoolByteBuffer) {
        ioWriter.send(message, messageSendingContext, messageSentCallback, ioBufferPoolByteBuffer);
    }

    @Override
    public <C> void send(ByteBufferBuilder byteBufferBuilder, C messageSendingContext, MessageSentCallback<C> messageSentCallback) {
        ioWriter.send(byteBufferBuilder, messageSendingContext, messageSentCallback);
    }

    @Override
    public void send(byte[] message) {
        ioWriter.send(message);
    }

    @Override
    public void send(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
        ioWriter.send(message, ioBufferPoolByteBuffer);
    }

    @Override
    public boolean waitForAllMessagesSent(Deadline maxWaitTime) {
        return maxWaitTime.waitAsLongAs(queue::hasUnsentMessages);
    }

    @Override
    public boolean waitForAllMessagesRead(Deadline maxWaitTime) {
        return maxWaitTime.waitAsLongAs(() -> processingReadOperation);
    }

    @Override
    public void processTask(Runnable task) {
        processTask(task, DEFAULT_TASK_CALLBACK);
    }

    @Override
    public void processTask(Runnable task, BiConsumer<Runnable, Exception> callback) {
        if (Thread.currentThread() == ioWorkerThread) {
            queue.executeTask(task, callback);
            return;
        }
        enqueueTask(task, callback);
    }

    private void enqueueTask(Runnable task, BiConsumer<Runnable, Exception> callback) {
        if (!queue.offerTask(task, callback) || connectionState == ConnectionState.DISCONNECTED) {
            callback.accept(task, new EOFException("Cannot process IOTask on disconnected session " + id));
            return;
        }
        queue.signalIOThread();
    }

    /**
     * Has the IO thread write the message just queued. A paused session writes it once it is resumed.
     */
    void signalIOThreadUnlessPaused() {
        if (!pauseRequested) {
            queue.signalIOThread();
        }
    }

    /**
     * Handles what other threads queued. IO thread only.
     */
    final void handleQueuedWork() throws IOException {
        boolean waitingForSocket = (selectionKey.interestOps() & SelectionKey.OP_WRITE) != 0;
        if (waitingForSocket || pauseRequested && !queue.hasQueuedTask()) {
            return;
        }
        onOperationWrite();
    }

    /**
     * Has the selector resume the write once the socket has room. IO thread only.
     */
    void resumeWriteWhenWritable() {
        try {
            selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
        } catch (CancelledKeyException ex) {
            // disconnected, or moving: the new worker registers the session for writes when it takes it
        }
    }

    final void onOperationRead(long localReceiveTimeInNanos) throws IOException {
        processingReadOperation = true;
        try {
            onOperationReadInternal(localReceiveTimeInNanos);
        } finally {
            processingReadOperation = false;
            if (disconnectionAfterRead) {
                disconnectionAfterRead = false;
                disconnect();
            }
        }
    }

    final boolean isDisconnectionAfterReadRequested() {
        return disconnectionAfterRead;
    }

    void onOperationReadInternal(long localReceiveTimeInNanos) throws IOException {
        CpuTimeStats localCpuTimeStats = cpuTimeStats;
        long localReadStartTime = activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_READ);
        long cpuTimeStart = localCpuTimeStats.startRead(localReadStartTime);
        processRead(localReceiveTimeInNanos, localReadStartTime);
        localCpuTimeStats.addRead(cpuTimeStart, activeIOStats);
    }

    void processRead(long localReceiveTimeInNanos, long localReadStartTime) throws IOException {
        int readenBytes = readFromSocket(readBuffer);
        activeIOStats.onSocketRead(this, readenBytes, localReadStartTime);
        processIOEventsListenerOnRead(readBuffer.flip(), localReceiveTimeInNanos);
        if (!readBuffer.hasRemaining() && !disconnectionAfterRead) {
            readBuffer = readBufferAllocator.grow(readBuffer, 1, maxReadBufferSize);
        }
    }

    void processIOEventsListenerOnRead(ByteBuffer readenBuffer, long localReceiveTimeInNanos) {
        long methodCallStartTimeInNanos = activeIOStats.getTimeInNanos(IOStats.Operation.IO_EVENTS_LISTENER_ON_READ);
        ioEventsListener.onRead(this, readenBuffer, localReceiveTimeInNanos);
        activeIOStats.onIOEventsListenerOnReadCall(this, methodCallStartTimeInNanos);
        readenBuffer.compact();
    }

    protected int readFromSocket(ByteBuffer dst) throws IOException {
        int readenBytes = socket.read(dst);
        if (readenBytes < 0) {
            throw new EOFException();
        }
        return readenBytes;
    }

    final void onOperationWrite() throws IOException {
        insideWriteCycle = true;
        try {
            onOperationWriteInternal();
        } finally {
            insideWriteCycle = false;
        }
    }

    void onOperationWriteInternal() throws IOException {
        // a read that overflows the queue writes it, and its own time already includes that
        queue.processPendingRequests(processingReadOperation ? InactiveCpuTimeStats.INSTANCE : cpuTimeStats);
    }

    /**
     * Whether a write took bytes from its message that have yet to reach the socket, as TLS does with the part of a
     * record the socket refused: until they leave, that message is not sent, however empty its buffer looks.
     */
    boolean hasUnflushedWrite() {
        return false;
    }

    /**
     * Drops what {@link #hasUnflushedWrite()} counts once its write has failed: kept, it would keep that message
     * pending after it is reported, and the disconnect would report it and release its context a second time.
     */
    void discardUnflushedWrite() {
    }

    protected int writeToSocket(ByteBuffer bufferOut) throws IOException {
        bufferOut.flip();
        return continueWriteToSocket(bufferOut);
    }

    protected int continueWriteToSocket(ByteBuffer bufferOut) throws IOException {
        int bytesWritten = 0;
        int lastWrite;
        do {
            lastWrite = socket.write(bufferOut);
            bytesWritten += lastWrite;
        } while (lastWrite > 0 && bufferOut.hasRemaining());
        return bytesWritten;
    }

    /**
     * Only ever runs on the IO thread, the single consumer of the queue: go through {@link #stop}.
     */
    void disconnect() {
        if (connectionState == ConnectionState.DISCONNECTED) {
            return;
        }
        connectionState = ConnectionState.DISCONNECTED;
        if (hasActiveSelectionKey()) {
            selectionKey.cancel();
        }
        if (socket.isOpen()) {
            try {
                socket.close();
            } catch (IOException e) {
                log.info("Failed to close socket on IOSession {}", id, e);
            }
        }
        queue.cancelAll();
        try {
            ioEventsListener.onDisconnected(this);
            activeIOStats.onSessionClosed(this);
            // last, and not before the cancelled writes above: their callbacks are handed the very buffers this pool
            // owns, and on a direct pool that memory is freed here, not garbage collected
            releasePooledBuffers();
        } finally {
            disconnected.complete(null);
        }
    }

    void disconnectUnlessAlreadyDone() {
        if (connectionState != ConnectionState.DISCONNECTED) {
            disconnect();
        }
    }

    /**
     * Ends a session that {@link #start} refused or failed to start: {@code onConnected} never fired, so there is no
     * queued work to cancel and no stats to close, only the socket and the buffer pool to release.
     */
    void closeNeverConnected() {
        started.set(false);
        connectionState = ConnectionState.DISCONNECTED;
        try {
            socket.close();
        } catch (IOException e) {
            log.info("Failed to close socket on IOSession {}", id, e);
        }
        try {
            ioEventsListener.onDisconnected(this);
            releasePooledBuffers();
        } finally {
            disconnected.complete(null);
        }
    }

    void releasePooledBuffers() {
        if (!sharedIOBufferPool) {
            ioBufferPool.stop();
        }
    }

    private enum ConnectionState {
        NOT_CONNECTED, CONNECTED, DISCONNECTED
    }
}
