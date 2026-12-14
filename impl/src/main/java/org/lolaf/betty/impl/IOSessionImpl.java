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
import org.lolaf.ringos.idling.BackoffIdleStrategy;
import org.lolaf.ringos.idling.RetryStrategy;
import org.lolaf.ringos.rb.RingBuffer;
import org.lolaf.ringos.rb.RingBufferFactory;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntFunction;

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
    private final RingBuffer<IOThreadRequest> ioThreadRequests;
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
    private final WriteWatermarkStateTracker writeWatermarkState;
    private final int maxBytesCountPerWriteCycle;
    private final boolean orderedWrites;
    @Getter(AccessLevel.PACKAGE)
    private final AtomicBoolean started;
    private final IntFunction<ByteBuffer> readBufferAllocator;
    @Getter(AccessLevel.PACKAGE)
    private final int maxReadBufferSize;
    private final ReadBufferGrowthStrategy readBufferGrowthStrategy;
    private final FullReadBufferHandler fullReadBufferHandler;
    @Getter(AccessLevel.PACKAGE)
    private final boolean trackReceiveTime;
    private final Set<IOSessionTag> tags;
    private final IOThreadRequest localIOThreadRequest;
    private final IOThreadRequest pendingWrite;
    private final Consumer<IOThreadRequest> localIOThreadWorkRequestConsumer;
    private final IOStats ioStats;
    private final CpuTimeStats cpuTimeStats;
    private final RingBuffer.EventTranslatorTwoArg<IOThreadRequest, Runnable, BiConsumer<Runnable, Exception>> translateTask;
    private final IOWriter inactiveIOWriter;
    private final CompletableFuture<Void> disconnected;
    private final CompletionStage<Void> whenDisconnected;
    private volatile ConnectionState connectionState;
    private boolean insideWriteCycle;
    private volatile Consumer<IOSession> sessionStoppedConsumer;
    private Thread ioWorkerThread;
    private RetryStrategy ioThreadSocketWriteRequestsRetryStrategy;
    private RetryStrategy ioThreadTaskRequestsRetryStrategy;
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
    private IOSessionTag[] tagsArray;
    private Runnable wakeupSelectorIfNeeded;
    private boolean ioWorkerStatsEnabled;
    private volatile boolean processingReadOperation;
    private boolean disconnectionAfterRead;
    // what was last asked, which the IO thread copies to the plain field the writes read
    private volatile boolean pauseRequested;
    private boolean paused;
    @Getter(AccessLevel.PACKAGE)
    private IOWorkerImpl ownerWorker;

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
        this.pendingWrite = new IOThreadRequest(0);
        this.orderedWrites = ioSettings.isOrderedWrites();
        this.translateTask = this::translateTask;
        this.inactiveIOWriter = new InactiveIOWriter();
        this.disconnected = new CompletableFuture<>();
        this.whenDisconnected = disconnected.minimalCompletionStage();
        // ordered writes make the IO thread queue its own messages, and so a producer of the ring on top of whichever
        // application threads write to the session
        this.ioThreadRequests = ioSettings.isMultiThreadedWriteAPICalls() || orderedWrites
                ? RingBufferFactory.build(RingBufferFactory.AccessType.SINGLE_CONSUMER_MULTI_PRODUCER, ioSettings.getTasksRingBufferSize(), IOThreadRequest::new)
                : RingBufferFactory.build(RingBufferFactory.AccessType.SINGLE_CONSUMER_SINGLE_PRODUCER, ioSettings.getTasksRingBufferSize(), IOThreadRequest::new);
        this.ioBufferPool = sharedIOBufferPool != null ? sharedIOBufferPool : ioSettings.getWriteIoBufferPoolSettings().newInstance();
        this.sharedIOBufferPool = sharedIOBufferPool != null;
        this.readBufferAllocator = ioSettings.isReadDirectBuffer() ? ByteBuffer::allocateDirect : ByteBuffer::allocate;
        this.readBuffer = readBufferAllocator.apply(ioSettings.getReadBufferSize());
        this.maxReadBufferSize = ioSettings.getMaxReadBufferSize();
        this.readBufferGrowthStrategy = ioSettings.getReadBufferGrowthStrategy();
        this.fullReadBufferHandler = maxReadBufferSize == ioSettings.getReadBufferSize()
                ? this::rejectFullReadBuffer
                : this::growFullReadBuffer;
        this.started = new AtomicBoolean(false);
        this.connectionState = ConnectionState.NOT_CONNECTED;
        this.ioWorkerThread = NO_IO_THREAD;
        this.localIOThreadRequest = new IOThreadRequest(0);
        this.localIOThreadWorkRequestConsumer = localIOThreadRequest::transferFromPoll;
        ioSettings.getSocketOptions().forEach((so, val) -> {
            try {
                socket.setOption(so, val);
            } catch (IOException e) {
                log.error("Failed to set socket option {}", so, e);
            }
        });
        this.id = clientSession ? baseBuilder.getId() : baseBuilder.getId() + ":" + socketAddress;
        this.remoteSessionsFilter = remoteSessionsFilter;
        this.writeWatermarkState = ioSettings.getWriteHighWatermark() > 0 && ioSettings.getWriteLowWatermark() > 0
                ? new ActiveWriteWatermarkStateTracker(ioSettings.getWriteHighWatermark(), ioSettings.getWriteLowWatermark(), new AtomicInteger(), this, ioEventsListener)
                : InactiveWriteWatermarkStateTracker.INSTANCE;
        this.ioWriter = new ActiveIOWriter();
        IOStats localIOStats = baseBuilder.getIoStatsProvider().get(this);
        this.ioStats = localIOStats instanceof IOStats.VoidStats ? localIOStats : new FailSafeIOStats(localIOStats);
        this.activeIOStats = ioStats.enabledByDefault() ? ioStats : IOStats.VoidStats.getInstance();
        this.maxBytesCountPerWriteCycle = ioSettings.getMaxBytesCountPerWriteCycle();
        this.trackReceiveTime = ioSettings.isTrackReceiveTime();
        this.tags = new HashSet<>();
        this.tagsArray = new IOSessionTag[0];
        this.cpuTimeStats = new CpuTimeStats();
    }

    static void checkReadBufferSizes(IOSettings ioSettings) {
        if (ioSettings.getMaxReadBufferSize() < ioSettings.getReadBufferSize()) {
            throw new IllegalArgumentException("maxReadBufferSize " + ioSettings.getMaxReadBufferSize()
                    + " is smaller than readBufferSize " + ioSettings.getReadBufferSize());
        }
    }

    private static void discardRemaining(ByteBuffer bufferOut) {
        if (bufferOut != null) {
            bufferOut.position(bufferOut.limit());
        }
    }

    private RetryStrategy getRetryStrategy(Consumer<IOSession> ringBufferFullConsumer) {
        return new RetryStrategy() {
            private final BackoffIdleStrategy idleStrategy = new BackoffIdleStrategy();
            private final IOSessionImpl ioSession = IOSessionImpl.this;

            @Override
            public void reset() {
                idleStrategy.reset();
                ringBufferFullConsumer.accept(ioSession);
            }

            @Override
            public boolean awaitRetry() {
                idleStrategy.idle();
                return hasIOThreadLeft();
            }

            private boolean hasIOThreadLeft() {
                return connectionState != ConnectionState.DISCONNECTED && ioWorkerThread.isAlive();
            }
        };
    }

    void toggleIoStats(boolean enable) {
        this.activeIOStats = enable ? ioStats : IOStats.VoidStats.getInstance();
    }

    void toggleIOBufferPoolStats(boolean enable) {
        if (!sharedIOBufferPool) {
            ioBufferPool.toggleIOBufferPoolStats(enable);
        }
    }

    void onIOWorkerStatsEnabled(boolean enabled) {
        ioWorkerStatsEnabled = enabled;
        cpuTimeStats.reset();
    }

    CpuTimeStats onIOWorkerStats(CpuTimeStats transferTo) {
        cpuTimeStats.transfer(transferTo);
        cpuTimeStats.reset();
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
        if (IOWorkerImpl.isIOWorkerThread()) {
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
            if (hasQueuedTask()) {
                selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
            }
        } catch (CancelledKeyException ex) {
            log.debug("IOSession {} is disconnected, or moving and then its new IO worker applies the request", id);
        }
    }

    private boolean hasQueuedTask() {
        AtomicBoolean taskFound = new AtomicBoolean();
        ioThreadRequests.forEach(request -> {
            if (request.isTask()) {
                taskFound.set(true);
            }
        });
        return taskFound.get();
    }

    boolean isOnSelector(Selector selector) {
        return hasActiveSelectionKey() && selectionKey.selector() == selector;
    }

    boolean isConnectionAllowed() {
        return remoteSessionsFilter.allow(socketAddress, null);
    }

    private void nothingToDo() {
        // well nothing to do
    }

    boolean start(Selector selector, Runnable wakeupAction, Consumer<IOSession> sessionStoppedConsumer,
                  Consumer<IOSession> tasksRingBufferFullConsumer, Consumer<IOSession> writesRingBufferFullConsumer,
                  Thread ioWorkerThread, IOWorker ioWorker) throws IOException {
        started.set(true);
        if (!isConnectionAllowed()) {
            return false;
        }
        prepareForIO(selector, wakeupAction, sessionStoppedConsumer, tasksRingBufferFullConsumer,
                writesRingBufferFullConsumer, ioWorkerThread, ioWorker);
        notifyConnected();
        return true;
    }

    /**
     * Everything {@link #start} does to make the session able to do I/O, short of declaring it usable: the selection
     * key exists once this returns, so the session is receiving readiness events.
     */
    void prepareForIO(Selector selector, Runnable wakeupAction, Consumer<IOSession> sessionStoppedConsumer,
                      Consumer<IOSession> tasksRingBufferFullConsumer, Consumer<IOSession> writesRingBufferFullConsumer,
                      Thread ioWorkerThread, IOWorker ioWorker) throws IOException {
        this.sessionStoppedConsumer = sessionStoppedConsumer;
        this.ioThreadTaskRequestsRetryStrategy = getRetryStrategy(tasksRingBufferFullConsumer);
        this.ioThreadSocketWriteRequestsRetryStrategy = getRetryStrategy(writesRingBufferFullConsumer);
        if (!sharedIOBufferPool) {
            ioBufferPool.start(this);
        }
        attachToIOWorker(selector, wakeupAction, sessionStoppedConsumer, tasksRingBufferFullConsumer, writesRingBufferFullConsumer, ioWorkerThread, ioWorker);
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

    void attachToIOWorker(Selector selector, Runnable wakeupAction, Consumer<IOSession> sessionStoppedConsumer,
                          Consumer<IOSession> tasksRingBufferFullConsumer, Consumer<IOSession> writesRingBufferFullConsumer,
                          Thread ioWorkerThread, IOWorker ioWorker) throws IOException {
        this.ownerWorker = (IOWorkerImpl) ioWorker;
        this.sessionStoppedConsumer = sessionStoppedConsumer;
        this.ioThreadTaskRequestsRetryStrategy = getRetryStrategy(tasksRingBufferFullConsumer);
        this.ioThreadSocketWriteRequestsRetryStrategy = getRetryStrategy(writesRingBufferFullConsumer);
        this.ioWorkerThread = ioWorkerThread;
        this.wakeupSelectorIfNeeded = wakeupAction != null ? wakeupAction : this::nothingToDo;
        this.selectionKey = socket.register(selector, 0, this);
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
        generateTagsArray();
    }

    @Override
    public void removeTag(IOSessionTag tag) {
        tags.remove(tag);
        generateTagsArray();
    }

    private void generateTagsArray() {
        tagsArray = tags.toArray(tags.toArray(new IOSessionTag[0]));
    }

    @Override
    public boolean matchesTag(IOSessionTag tag) {
        IOSessionTag[] localTags = tagsArray;
        for (IOSessionTag localTag : localTags) {
            if (localTag.equals(tag)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean matchesTags(IOSessionTag... tags) {
        IOSessionTag[] localTags = tagsArray;
        if (localTags.length < tags.length) {
            return false;
        }
        for (IOSessionTag tag : tags) {
            boolean match = false;
            for (IOSessionTag localTag : localTags) {
                if (localTag.equals(tag)) {
                    match = true;
                    break;
                }
            }
            if (!match) {
                return false;
            }
        }
        return true;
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
            if (sessionStoppedConsumer != null) {
                sessionStoppedConsumer.accept(this);
            }
            tags.clear();
            generateTagsArray();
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
        if (IOWorkerImpl.isIOWorkerThread()) {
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
            while (connectionState != ConnectionState.DISCONNECTED && hasUnsentMessages()) {
                int queued = ioThreadRequests.getSize();
                int halfOut = pendingWriteRemaining();
                onOperationWrite();
                if (ioThreadRequests.getSize() >= queued && pendingWriteRemaining() >= halfOut) {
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

    /**
     * Grows a <b>flipped</b> read buffer by {@code increasePercentage}, never past {@code maxSize}, keeping what it
     * still holds. {@code maxSize} is a ceiling: the result may well be smaller than it, and smaller than the caller
     * hoped for.
     */
    ByteBuffer resizeReadBuffer(ByteBuffer buffer, double increasePercentage, int maxSize) {
        int newSize = buffer.capacity() + (int) (buffer.capacity() * increasePercentage);
        newSize = Math.min(maxSize, newSize);
        ByteBuffer newReadBuffer = readBufferAllocator.apply(newSize);
        if (buffer.hasRemaining()) {
            newReadBuffer.put(buffer);
        }
        return newReadBuffer;
    }

    /**
     * Returns a <b>write mode</b> read buffer with room for {@code requiredFreeSpace} more bytes, keeping whatever
     * has already been written into the current one, or that same buffer when it has the room already.
     */
    ByteBuffer growReadBufferFor(ByteBuffer buffer, int requiredFreeSpace) {
        if (buffer.remaining() >= requiredFreeSpace) {
            return buffer;
        }
        ByteBuffer grown = readBufferAllocator.apply(buffer.position() + requiredFreeSpace);
        if (buffer.position() > 0) {
            grown.put(buffer.flip());
        }
        return grown;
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
        return maxWaitTime.waitAsLongAs(this::hasUnsentMessages);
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
            executeTask(task, callback);
            return;
        }
        enqueueTask(task, callback);
    }

    private void enqueueTask(Runnable task, BiConsumer<Runnable, Exception> callback) {
        if (!ioThreadRequests.offerRetrying(translateTask, task, callback, ioThreadTaskRequestsRetryStrategy)) {
            callback.accept(task, new EOFException("Cannot process IOTask on disconnected session " + id));
            return;
        }
        try {
            selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
            wakeupSelectorIfNeeded.run();
        } catch (CancelledKeyException ex) {
            // not disconnected, so detached for a migration: the new worker runs the task
            if (connectionState == ConnectionState.DISCONNECTED) {
                callback.accept(task, new EOFException("Cannot process IOTask on disconnected session " + id));
            }
        }
    }

    private void translateTask(IOThreadRequest wr, Runnable task, BiConsumer<Runnable, Exception> callback) {
        wr.translate(task, callback);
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
        if (ioWorkerStatsEnabled) {
            long localReadStartTime = activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_READ);
            long cpuTimeStart = cpuTimeInNanos(localReadStartTime);
            processRead(localReceiveTimeInNanos, localReadStartTime);
            cpuTimeStats.readCpuTimeInNanos += cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_READ)) - cpuTimeStart;
            return;
        }
        processRead(localReceiveTimeInNanos, activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_READ));
    }

    private long cpuTimeInNanos(long ioStatsTimeInNanos) {
        // an IOStats that is off or does not time the operation returns a constant, which would hide the load
        return ownerWorker.isLoadMeasured() ? System.nanoTime() : ioStatsTimeInNanos;
    }

    void processRead(long localReceiveTimeInNanos, long localReadStartTime) throws IOException {
        int readenBytes = readFromSocket(readBuffer);
        activeIOStats.onSocketRead(this, readenBytes, localReadStartTime);
        processIOEventsListenerOnRead(readBuffer.flip(), localReceiveTimeInNanos);
        if (!readBuffer.hasRemaining() && !disconnectionAfterRead) {
            readBuffer = fullReadBufferHandler.onFull(readBuffer, 1, maxReadBufferSize);
        }
    }

    /**
     * Returns a write mode buffer holding what {@code buffer} holds, sized by
     * {@link IOSettings#getReadBufferGrowthStrategy()} but never below {@code requiredFreeSpace} bytes of room nor
     * above {@code maxCapacity}.
     *
     * @throws ReadBufferFullException when the room does not fit within {@code maxCapacity}, or growth is disabled
     */
    ByteBuffer makeRoomInReadBuffer(ByteBuffer buffer, int requiredFreeSpace, int maxCapacity) throws ReadBufferFullException {
        return fullReadBufferHandler.onFull(buffer, requiredFreeSpace, maxCapacity);
    }

    private ByteBuffer rejectFullReadBuffer(ByteBuffer buffer, int requiredFreeSpace, int maxCapacity) throws ReadBufferFullException {
        throw new ReadBufferFullException(id, maxCapacity);
    }

    private ByteBuffer growFullReadBuffer(ByteBuffer buffer, int requiredFreeSpace, int maxCapacity) throws ReadBufferFullException {
        long neededCapacity = (long) buffer.position() + requiredFreeSpace;
        if (neededCapacity > maxCapacity) {
            throw new ReadBufferFullException(id, maxCapacity);
        }
        int requested = readBufferGrowthStrategy.grow(buffer.duplicate().flip().asReadOnlyBuffer(), buffer.capacity(), maxCapacity);
        int capacity = (int) Math.min(Math.max(requested, neededCapacity), maxCapacity);
        return readBufferAllocator.apply(capacity).put(buffer.flip());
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
        if (ioWorkerStatsEnabled && !processingReadOperation) {
            processPendingRequestsWithStats(maxBytesCountPerWriteCycle);
            return;
        }
        processPendingRequests(maxBytesCountPerWriteCycle);
    }

    private void processPendingRequests(int maxWritableBytesCount) throws IOException {
        if (isPendingWriteNotFullyWritten()) {
            maxWritableBytesCount -= resumePendingWrite(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
        }
        // nothing may be polled while a message is half out, whoever left it there: a request taken from the ring now
        // would put its bytes in the middle of that one
        while (canContinueProcessingIOThreadRequests(maxWritableBytesCount)
                && ioThreadRequests.poll(localIOThreadWorkRequestConsumer)) {
            if (localIOThreadRequest.isIOWriteOperation()) {
                maxWritableBytesCount -= processIOWriteOperationForRegularBuffer(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
            } else if (localIOThreadRequest.isIOWriteOperationWithByteBufferBuilder()) {
                maxWritableBytesCount -= processIOWriteOperationForByteBufferBuilder(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
            } else {
                executeTask(localIOThreadRequest.task, localIOThreadRequest.taskCallback);
                localIOThreadRequest.cleanIOThreadTask();
            }
        }
        clearWriteInterestUnlessRequeued();
    }

    private void processPendingRequestsWithStats(int maxWritableBytesCount) throws IOException {
        if (isPendingWriteNotFullyWritten()) {
            long resumeStartTime = activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
            long cpuTimeStart = cpuTimeInNanos(resumeStartTime);
            maxWritableBytesCount -= resumePendingWrite(resumeStartTime);
            cpuTimeStats.writeCpuTimeInNanos += cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
        }
        while (canContinueProcessingIOThreadRequests(maxWritableBytesCount)
                && ioThreadRequests.poll(localIOThreadWorkRequestConsumer)) {
            if (localIOThreadRequest.isIOWriteOperation()) {
                long startTime = activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
                long cpuTimeStart = cpuTimeInNanos(startTime);
                maxWritableBytesCount -= processIOWriteOperationForRegularBuffer(startTime);
                cpuTimeStats.writeCpuTimeInNanos += cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
            } else if (localIOThreadRequest.isIOWriteOperationWithByteBufferBuilder()) {
                long startTime = activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE);
                long cpuTimeStart = cpuTimeInNanos(startTime);
                maxWritableBytesCount -= processIOWriteOperationForByteBufferBuilder(startTime);
                cpuTimeStats.writeCpuTimeInNanos += cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE)) - cpuTimeStart;
            } else {
                long cpuTimeStart = cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_THREAD_TASK));
                executeTask(localIOThreadRequest.task, localIOThreadRequest.taskCallback);
                localIOThreadRequest.cleanIOThreadTask();
                cpuTimeStats.tasksCpuTimeInNanos += cpuTimeInNanos(activeIOStats.getTimeInNanos(IOStats.Operation.IO_THREAD_TASK)) - cpuTimeStart;
            }
        }
        clearWriteInterestUnlessRequeued();
    }

    private boolean canContinueProcessingIOThreadRequests(int maxWritableBytesCount) {
        return isPendingWriteFullyWritten() && maxWritableBytesCount >= 0;
    }

    private void clearWriteInterestUnlessRequeued() {
        selectionKey.interestOpsAnd(~SelectionKey.OP_WRITE);
        if (ioThreadRequests.isNotEmpty() || isPendingWriteNotFullyWritten()) {
            selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
        }
    }

    private int processIOWriteOperationForByteBufferBuilder(long localWriteStartTimeInNanos) throws IOException {
        ByteBufferBuilder bbb = localIOThreadRequest.byteBufferBuilder;
        ByteBuffer bufferOut = null;
        try {
            localIOThreadRequest.watermarkEnqueuedBytes = bbb.getEstimatedByteBufferSize();
            bufferOut = build(bbb);
            // from here the built buffer is the write, so a partial one resumes as an ordinary buffer
            localIOThreadRequest.byteBuffer = bufferOut;
            localIOThreadRequest.ioBufferPoolByteBuffer = bbb.isPooledByteBuffer();
            return writeBufferOut(localIOThreadRequest, false, localWriteStartTimeInNanos);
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

    private int processIOWriteOperationForRegularBuffer(long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = localIOThreadRequest.byteBuffer;
        try {
            localIOThreadRequest.watermarkEnqueuedBytes = bufferOut.position();
            return writeBufferOut(localIOThreadRequest, false, localWriteStartTime);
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

    private int resumePendingWrite(long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = pendingWrite.byteBuffer;
        // read before the write: its own callback can hand the slot to another message
        boolean pooledBuffer = pendingWrite.ioBufferPoolByteBuffer;
        try {
            return writeBufferOut(pendingWrite, true, localWriteStartTime);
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

    private int writeBufferOut(IOThreadRequest request, boolean resuming, long localWriteStartTime) throws IOException {
        ByteBuffer bufferOut = request.byteBuffer;
        int consumedBefore = resuming ? bufferOut.position() : 0;
        int bytesWritten;
        try {
            bytesWritten = resuming ? continueWriteToSocket(bufferOut) : writeToSocket(bufferOut);
        } catch (IOException ex) {
            discardUnflushedWrite();
            reportWriteFailure(request, ex);
            throw ex;
        }
        activeIOStats.onSocketWrite(this, bytesWritten, localWriteStartTime);
        boolean complete = isFullyWritten(bufferOut);
        if (writeWatermarkState.isEnabled()) {
            int consumed = bufferOut.position() - consumedBefore;
            // a builder's estimate is what was counted in, and it is not always what it built: settle the difference
            // on the last write, or the in-flight count drifts by that much per message
            writeWatermarkState.onDequeued(complete ? consumed + request.watermarkEnqueuedBytes - bufferOut.limit() : consumed);
        }
        if (complete) {
            safelyProcessCallback(request.messageSentCallback,
                    request.messageSendingContext,
                    bufferOut,
                    request.writeFuture,
                    request.localSendTimeInNanos);
        }
        return bytesWritten;
    }

    private void executeTask(Runnable task, BiConsumer<Runnable, Exception> taskCallback) {
        try {
            ioEventsListener.onTask(this, task, taskCallback);
        } catch (Exception ex) {
            taskCallback.accept(task, ex);
        }
    }

    private <C> void safelyProcessCallback(MessageSentCallback<C> messageSentCallback, C messageSendingContext,
                                           ByteBuffer bufferOut, CompletableFuture<C> writeFuture, long localSendTimeInNanos) {
        long methodCallStartTimeInNanos = activeIOStats.getTimeInNanos(IOStats.Operation.IO_EVENTS_LISTENER_ON_WRITE);
        // whoever is handed the message has to walk it to read what was sent, track adn restore afterwards the position and limits
        int position = bufferOut.position();
        int limit = bufferOut.limit();
        try {
            if (messageSentCallback != null) {
                messageSentCallback.onMessageWriteCallback(bufferOut, null, messageSendingContext);
            } else if (writeFuture != null) {
                writeFuture.complete(messageSendingContext);
            } else {
                ioEventsListener.onWrite(this, bufferOut);
            }
        } catch (Exception processingException) {
            log.warn("Failed to process write callback on IO session {}", id, processingException);
        }
        activeIOStats.onIOEventsListenerOnWriteCallback(this, messageSendingContext, methodCallStartTimeInNanos);
        activeIOStats.onMessageSent(this, bufferOut, messageSendingContext, localSendTimeInNanos);
        bufferOut.limit(limit).position(position);
        releaseSendingContextIfNeeded(messageSendingContext);
    }

    private void reportWriteFailure(IOThreadRequest request, IOException ex) {
        safelyProcessCallbackOnIOException(ex, request.writeFuture, request.messageSentCallback,
                request.messageSendingContext, request.byteBuffer);
        discardRemaining(request.byteBuffer);
    }

    private <C> void safelyProcessCallbackOnIOException(IOException ex, CompletableFuture<C> writeFuture, MessageSentCallback<C> messageSentCallback, C messageSendingContext, ByteBuffer bufferOut) {
        try {
            if (messageSentCallback != null) {
                messageSentCallback.onMessageWriteCallback(bufferOut, ex, messageSendingContext);
            } else if (writeFuture != null) {
                writeFuture.completeExceptionally(ex);
            } else {
                ioEventsListener.onWriteFailure(this, bufferOut);
            }
        } catch (Exception processingException) {
            log.warn("Failed to process callback when processing IOException", processingException);
        }
        releaseSendingContextIfNeeded(messageSendingContext);
    }

    private void releaseSendingContextIfNeeded(Object messageSendingContext) {
        if (messageSendingContext instanceof ReleasableMessageSendingContext) {
            try {
                ((ReleasableMessageSendingContext) messageSendingContext).release();
            } catch (Exception releaseException) {
                log.warn("Failed to release message sending context on IO session {}", id, releaseException);
            }
        }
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

    private boolean isFullyWritten(ByteBuffer bufferOut) {
        return !bufferOut.hasRemaining() && !hasUnflushedWrite();
    }

    private boolean isPendingWriteNotFullyWritten() {
        ByteBuffer pendingWritesOut = pendingWrite.byteBuffer;
        return pendingWritesOut != null && !isFullyWritten(pendingWritesOut);
    }

    private boolean isPendingWriteFullyWritten() {
        return !isPendingWriteNotFullyWritten();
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

    private boolean hasUnsentMessages() {
        // an empty ring is not the end of the writing: the last message can be half out, held as the pending write
        return ioThreadRequests.isNotEmpty() || isPendingWriteNotFullyWritten();
    }

    /**
     * Only ever runs on the IO thread, the single consumer of {@code ioThreadRequests}: go through {@link #stop}.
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
        if (isPendingWriteNotFullyWritten()) {
            safelyProcessCallbackOnDisconnection(pendingWrite);
            pendingWrite.cleanRegularIOWriteOperation();
        }
        ioThreadRequests.forEach(request -> {
            if (request.isIOWriteOperation() || request.isIOWriteOperationWithByteBufferBuilder()) {
                safelyProcessCallbackOnDisconnection(request);
            } else {
                request.taskCallback.accept(request.task, new EOFException("Cancelled task " + request.task.getClass().getName() + " on IOSession " + id + " due to disconnection"));
            }
        });
        ioThreadRequests.clear();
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

    private int pendingWriteRemaining() {
        ByteBuffer pendingWritesOut = pendingWrite.byteBuffer;
        return pendingWritesOut == null ? 0 : pendingWritesOut.remaining();
    }

    private void safelyProcessCallbackOnDisconnection(IOThreadRequest threadRequest) {
        safelyProcessCallbackOnIOException(new EOFException("Cancelled socket write on IOSession " + id + " due to disconnection"),
                threadRequest.writeFuture, threadRequest.messageSentCallback, threadRequest.messageSendingContext, threadRequest.byteBuffer);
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

    @FunctionalInterface
    private interface FullReadBufferHandler {
        ByteBuffer onFull(ByteBuffer buffer, int requiredFreeSpace, int maxCapacity) throws ReadBufferFullException;
    }

    private interface IOThreadSender {

        boolean send(ByteBuffer message, IOWriter.MessageSentCallback<?> messageSentCallback, Object messageSendingContext,
                     CompletableFuture<?> writeFuture, boolean ioBufferPoolByteBuffer);
    }

    private interface WriteWatermarkStateTracker {

        void onEnqueued(int bytesCount);

        void onDequeued(int bytesCount);

        default boolean isEnabled() {
            return true;
        }
    }

    @Getter
    public static class CpuTimeStats {
        private long readCpuTimeInNanos;
        private long tasksCpuTimeInNanos;
        private long writeCpuTimeInNanos;

        void reset() {
            readCpuTimeInNanos = tasksCpuTimeInNanos = writeCpuTimeInNanos = 0;
        }

        void transfer(CpuTimeStats other) {
            other.readCpuTimeInNanos = readCpuTimeInNanos;
            other.tasksCpuTimeInNanos = tasksCpuTimeInNanos;
            other.writeCpuTimeInNanos = writeCpuTimeInNanos;
        }
    }

    @ToString(callSuper = true)
    private static class IOThreadRequest {
        private ByteBuffer byteBuffer;
        private ByteBufferBuilder byteBufferBuilder;
        private MessageSentCallback messageSentCallback;
        private Object messageSendingContext;
        private boolean ioBufferPoolByteBuffer;
        private long localSendTimeInNanos;
        private int watermarkEnqueuedBytes;
        private CompletableFuture writeFuture;
        private Runnable task;
        private BiConsumer<Runnable, Exception> taskCallback;

        private IOThreadRequest(int index) {
            // nothing to do
        }

        void translate(ByteBuffer byteBuffer, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
            this.localSendTimeInNanos = localSendTimeInNanos;
            this.byteBuffer = byteBuffer;
            this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
        }

        void translate(ByteBuffer byteBuffer, CompletableFuture<?> writeFuture, Object messageSendingContext, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
            this.localSendTimeInNanos = localSendTimeInNanos;
            this.byteBuffer = byteBuffer;
            this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
            this.messageSendingContext = messageSendingContext;
            this.writeFuture = writeFuture;
        }

        void translate(ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
            this.localSendTimeInNanos = localSendTimeInNanos;
            this.byteBuffer = byteBuffer;
            this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
            this.messageSendingContext = messageSendingContext;
            this.messageSentCallback = messageSentCallback;
        }

        void translate(ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, boolean ioBufferPoolByteBuffer, CompletableFuture writeFuture, long localSendTimeInNanos, int watermarkEnqueuedBytes) {
            this.localSendTimeInNanos = localSendTimeInNanos;
            this.byteBuffer = byteBuffer;
            this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
            this.writeFuture = writeFuture;
            this.messageSendingContext = messageSendingContext;
            this.messageSentCallback = messageSentCallback;
            this.watermarkEnqueuedBytes = watermarkEnqueuedBytes;
        }

        void translate(ByteBufferBuilder byteBufferBuilder, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, long localSendTimeInNanos) {
            this.localSendTimeInNanos = localSendTimeInNanos;
            this.byteBufferBuilder = byteBufferBuilder;
            this.messageSendingContext = messageSendingContext;
            this.messageSentCallback = messageSentCallback;
        }

        void translate(Runnable task, BiConsumer<Runnable, Exception> taskCallback) {
            this.task = task;
            this.taskCallback = taskCallback;
        }

        boolean isIOWriteOperation() {
            return this.byteBuffer != null;
        }

        boolean isIOWriteOperationWithByteBufferBuilder() {
            return this.byteBufferBuilder != null;
        }

        boolean isTask() {
            return this.task != null;
        }

        void cleanRegularIOWriteOperation() {
            this.byteBuffer = null;
            this.messageSentCallback = null;
            this.messageSendingContext = null;
            this.writeFuture = null;
        }

        void cleanByteBufferBuilderIOWriteOperation() {
            this.byteBufferBuilder = null;
            this.messageSentCallback = null;
            this.messageSendingContext = null;
        }

        void cleanIOThreadTask() {
            this.task = null;
            this.taskCallback = null;
        }

        void transferFromPoll(IOThreadRequest other) {
            if (other.byteBuffer != null) {
                this.byteBuffer = other.byteBuffer;
                this.ioBufferPoolByteBuffer = other.ioBufferPoolByteBuffer;
                this.localSendTimeInNanos = other.localSendTimeInNanos;
                this.watermarkEnqueuedBytes = other.watermarkEnqueuedBytes;
                this.messageSentCallback = other.messageSentCallback;
                this.messageSendingContext = other.messageSendingContext;
                this.writeFuture = other.writeFuture;
                other.cleanRegularIOWriteOperation();
            } else if (other.byteBufferBuilder != null) {
                this.byteBufferBuilder = other.byteBufferBuilder;
                this.localSendTimeInNanos = other.localSendTimeInNanos;
                this.messageSentCallback = other.messageSentCallback;
                this.messageSendingContext = other.messageSendingContext;
                other.cleanByteBufferBuilderIOWriteOperation();
            } else if (other.task != null) {
                this.task = other.task;
                this.taskCallback = other.taskCallback;
                other.cleanIOThreadTask();
            } else {
                throw new IllegalStateException("Should never have happened, we have a concurrency bug " + this);
            }
        }
    }

    private static class InactiveWriteWatermarkStateTracker implements WriteWatermarkStateTracker {

        static final WriteWatermarkStateTracker INSTANCE = new InactiveWriteWatermarkStateTracker();

        private InactiveWriteWatermarkStateTracker() {

        }

        @Override
        public void onEnqueued(int bytesCount) {
            // nothing to do
        }

        @Override
        public void onDequeued(int bytesCount) {
            // nothing to do
        }

        @Override
        public boolean isEnabled() {
            return false;
        }
    }

    private static class ActiveWriteWatermarkStateTracker implements WriteWatermarkStateTracker {
        private final int writeHighWatermark;
        private final int writeLowWatermark;
        private final AtomicInteger inFlightBytesToWrite;
        private final IOSession ioSession;
        private final IOEventsListener ioEventsListener;
        // the sender thread counts the enqueues and the IO worker the dequeues
        private final AtomicBoolean highWatermarkReached;

        public ActiveWriteWatermarkStateTracker(int writeHighWatermark, int writeLowWatermark, AtomicInteger inFlightBytesToWrite,
                                                IOSession ioSession, IOEventsListener ioEventsListener) {
            if (writeHighWatermark < writeLowWatermark) {
                throw new IllegalStateException("writeHighWatermark cannot be smaller than writeLowWatermark");
            }
            this.writeHighWatermark = writeHighWatermark;
            this.writeLowWatermark = writeLowWatermark;
            this.inFlightBytesToWrite = inFlightBytesToWrite;
            this.ioSession = ioSession;
            this.ioEventsListener = ioEventsListener;
            this.highWatermarkReached = new AtomicBoolean();
        }

        @Override
        public void onEnqueued(int bytesCount) {
            // what the add returned, never a second read: the other thread moves the same counter, and re-reading it
            // reports a total that has already left the edge being announced
            int inFlightBytes = inFlightBytesToWrite.addAndGet(bytesCount);
            if (inFlightBytes >= writeHighWatermark && highWatermarkReached.compareAndSet(false, true)) {
                ioEventsListener.onWatermarkEvent(ioSession, true, inFlightBytes);
            }
        }

        @Override
        public void onDequeued(int bytesCount) {
            int inFlightBytes = inFlightBytesToWrite.addAndGet(-bytesCount);
            if (inFlightBytes <= writeLowWatermark && highWatermarkReached.compareAndSet(true, false)) {
                ioEventsListener.onWatermarkEvent(ioSession, false, inFlightBytes);
            }
        }
    }

    private class InactiveIOWriter implements IOWriter {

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
            ioEventsListener.onWriteFailure(IOSessionImpl.this, ByteBuffer.wrap(message));
        }

        @Override
        public void send(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
            ioEventsListener.onWriteFailure(IOSessionImpl.this, message.flip());
        }

        @Override
        public <C> CompletableFuture<C> send(ByteBuffer message, C messageSendingContext, boolean ioBufferPoolByteBuffer) {
            releaseSendingContextIfNeeded(messageSendingContext);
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
                releaseSendingContextIfNeeded(messageSendingContext);
            }
        }
    }

    private class ActiveIOWriter implements IOWriter {

        private final RingBuffer.EventTranslatorFourArg<IOThreadRequest, ByteBuffer, MessageSentCallback<?>, Object, Boolean> translateSendWithCallback = this::translateSendWithCallback;
        private final RingBuffer.EventTranslatorFourArg<IOThreadRequest, ByteBuffer, CompletableFuture<?>, Object, Boolean> translateSendWithFuture = this::translateSendWithFuture;
        private final RingBuffer.EventTranslatorTwoArg<IOThreadRequest, ByteBuffer, Boolean> translateSend = this::translateSend;
        private final RingBuffer.EventTranslatorThreeArg<IOThreadRequest, ByteBufferBuilder, MessageSentCallback<?>, Object> translateSendWithByteBufferBuilder = this::translateSendByteBufferBuilder;
        private final IOSession ioSession = IOSessionImpl.this;
        private final IOThreadSender ioThreadSender = orderedWrites ? this::declineSendOnIOThread : this::sendOnIOThread;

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
            wr.translate(byteBuffer, ioBufferPoolByteBuffer, activeIOStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
        }

        private void translateSendByteBufferBuilder(IOThreadRequest wr, ByteBufferBuilder byteBufferBuilder, MessageSentCallback<?> messageSentCallback,
                                                    Object messageSendingContext) {
            wr.translate(byteBufferBuilder, messageSentCallback, messageSendingContext, activeIOStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
        }

        private void translateSendWithFuture(IOThreadRequest wr, ByteBuffer byteBuffer, CompletableFuture<?> writeFuture,
                                             Object messageSendingContext, Boolean ioBufferPoolByteBuffer) {
            wr.translate(byteBuffer, writeFuture, messageSendingContext, ioBufferPoolByteBuffer,
                    activeIOStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
        }

        private void translateSendWithCallback(IOThreadRequest wr, ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback,
                                               Object messageSendingContext, Boolean ioBufferPoolByteBuffer) {
            wr.translate(byteBuffer, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer,
                    activeIOStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE));
        }

        @Override
        public <C> CompletableFuture<C> send(ByteBuffer message, C messageSendingContext, boolean ioBufferPoolByteBuffer) {
            if (Thread.currentThread() == ioWorkerThread) {
                CompletableFuture<C> ioThreadFuture = new CompletableFuture<>();
                if (sendInIOThread(message, messageSendingContext, null, ioBufferPoolByteBuffer, ioThreadFuture)) {
                    return ioThreadFuture;
                }
                int enqueuedBytes = onWriteQueueing(message);
                if (offerOrDrainAndRetry(translateSendWithFuture, message, ioThreadFuture, messageSendingContext, ioBufferPoolByteBuffer)) {
                    registerWriteOperationIfNeeded();
                    return ioThreadFuture;
                }
                onWriteQueueingFailed(enqueuedBytes);
                releaseSendingContextIfNeeded(messageSendingContext);
                return CompletableFuture.failedFuture(writeRingFull());
            }
            CompletableFuture<C> future = new CompletableFuture<>();
            int enqueuedBytes = onWriteQueueing(message);
            if (!ioThreadRequests.offerRetrying(translateSendWithFuture, message, future, messageSendingContext, ioBufferPoolByteBuffer, ioThreadSocketWriteRequestsRetryStrategy)) {
                onWriteQueueingFailed(enqueuedBytes);
                return inactiveIOWriter.send(message, messageSendingContext, ioBufferPoolByteBuffer);
            }
            registerWriteOperationIfNeeded();
            return future;
        }

        @Override
        public <C> void send(ByteBuffer message, C messageSendingContext, MessageSentCallback<C> messageSentCallback, boolean ioBufferPoolByteBuffer) {
            if (Thread.currentThread() == ioWorkerThread) {
                if (sendInIOThread(message, messageSendingContext, messageSentCallback, ioBufferPoolByteBuffer, null)) {
                    return;
                }
                int enqueuedBytes = onWriteQueueing(message);
                if (offerOrDrainAndRetry(translateSendWithCallback, message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer)) {
                    registerWriteOperationIfNeeded();
                    return;
                }
                onWriteQueueingFailed(enqueuedBytes);
                safelyProcessCallbackOnIOException(writeRingFull(), null, messageSentCallback, messageSendingContext, message);
                return;
            }
            int enqueuedBytes = onWriteQueueing(message);
            if (!ioThreadRequests.offerRetrying(translateSendWithCallback, message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer, ioThreadSocketWriteRequestsRetryStrategy)) {
                onWriteQueueingFailed(enqueuedBytes);
                inactiveIOWriter.send(message, messageSendingContext, messageSentCallback, ioBufferPoolByteBuffer);
                return;
            }
            registerWriteOperationIfNeeded();
        }

        @Override
        public void send(byte[] message) {
            send(ioBufferPool.borrowByteBuffer(message.length).put(message), true);
        }

        @Override
        public void send(ByteBuffer message, boolean ioBufferPoolByteBuffer) {
            if (Thread.currentThread() == ioWorkerThread) {
                if (sendInIOThread(message, null, null, ioBufferPoolByteBuffer, null)) {
                    return;
                }
                int enqueuedBytes = onWriteQueueing(message);
                if (offerOrDrainAndRetry(translateSend, message, ioBufferPoolByteBuffer)) {
                    registerWriteOperationIfNeeded();
                    return;
                }
                onWriteQueueingFailed(enqueuedBytes);
                ioEventsListener.onWriteFailure(ioSession, message.flip());
                return;
            }
            int enqueuedBytes = onWriteQueueing(message);
            if (!ioThreadRequests.offerRetrying(translateSend, message, ioBufferPoolByteBuffer, ioThreadSocketWriteRequestsRetryStrategy)) {
                onWriteQueueingFailed(enqueuedBytes);
                inactiveIOWriter.send(message, ioBufferPoolByteBuffer);
                return;
            }
            registerWriteOperationIfNeeded();
        }

        @Override
        public <C> void send(ByteBufferBuilder byteBufferBuilder, C messageSendingContext, MessageSentCallback<C> messageSentCallback) {
            if (Thread.currentThread() == ioWorkerThread) {
                // !paused as well: this branch builds the message before offering it, and a declined send would have
                // nowhere to put one the builder can no longer be asked for a second time
                if (!orderedWrites && !paused && isPendingWriteFullyWritten()) {
                    try {
                        ioThreadSender.send(byteBufferBuilder.build(), messageSentCallback, messageSendingContext, null, byteBufferBuilder.isPooledByteBuffer());
                    } catch (IOException ex) {
                        // for byteBufferBuilder.build()
                        safelyProcessCallbackOnIOException(ex, null, messageSentCallback, messageSendingContext, null);
                    }
                    return;
                }
                int estimatedBytes = 0;
                if (writeWatermarkState.isEnabled()) {
                    estimatedBytes = byteBufferBuilder.getEstimatedByteBufferSize();
                    writeWatermarkState.onEnqueued(estimatedBytes);
                }
                if (offerOrDrainAndRetry(translateSendWithByteBufferBuilder, byteBufferBuilder, messageSentCallback, messageSendingContext)) {
                    notifyQueued(byteBufferBuilder);
                    registerWriteOperationIfNeeded();
                    return;
                }
                onWriteQueueingFailed(estimatedBytes);
                safelyProcessCallbackOnIOException(writeRingFull(), null, messageSentCallback, messageSendingContext, null);
                return;
            }
            int enqueuedBytes = 0;
            if (writeWatermarkState.isEnabled()) {
                // important enqueue first as the ioThreadRequests could be faster processing the byteBufferBuilder and call release() before calling getEstimatedByteBufferSize()
                enqueuedBytes = byteBufferBuilder.getEstimatedByteBufferSize();
                writeWatermarkState.onEnqueued(enqueuedBytes);
            }
            if (!ioThreadRequests.offerRetrying(translateSendWithByteBufferBuilder, byteBufferBuilder, messageSentCallback, messageSendingContext, ioThreadSocketWriteRequestsRetryStrategy)) {
                onWriteQueueingFailed(enqueuedBytes);
                inactiveIOWriter.send(byteBufferBuilder, messageSendingContext, messageSentCallback);
                return;
            }
            registerWriteOperationIfNeeded();
        }

        private void registerWriteOperationIfNeeded() {
            if (paused) {
                return;
            }
            try {
                selectionKey.interestOpsOr(SelectionKey.OP_WRITE);
                wakeupSelectorIfNeeded.run();
            } catch (CancelledKeyException ex) {
                // disconnected, or moving: the new worker registers the session for writes when it takes it. Waiting for
                // that would freeze an IO thread sending to a session that is moving to it
            }
        }

        private <C> boolean sendInIOThread(ByteBuffer message, C messageSendingContext, MessageSentCallback<C> messageSentCallback, boolean ioBufferPoolByteBuffer, CompletableFuture<?> writeFuture) {
            return isPendingWriteFullyWritten() && ioThreadSender.send(message, messageSentCallback, messageSendingContext, writeFuture, ioBufferPoolByteBuffer);
        }

        private void notifyQueued(ByteBufferBuilder byteBufferBuilder) {
            try {
                byteBufferBuilder.onQueued();
            } catch (Exception ex) {
                log.warn("Failed to notify a queued ByteBufferBuilder on IO session {}", id, ex);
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
            if (insideWriteCycle || paused) {
                return false;
            }
            try {
                onOperationWrite();
                return true;
            } catch (IOException ex) {
                // the session is finished, but this is not where that is handled: let the send fail like any other and
                // leave the disconnection to the IO worker's own error path
                log.debug("Failed to drain the write queue of IO session {}: {}", id, ex.getMessage());
                return false;
            }
        }

        private int onWriteQueueing(ByteBuffer message) {
            if (!writeWatermarkState.isEnabled()) {
                return 0;
            }
            int enqueuedBytes = message.position();
            writeWatermarkState.onEnqueued(enqueuedBytes);
            return enqueuedBytes;
        }

        private void onWriteQueueingFailed(int enqueuedBytes) {
            if (writeWatermarkState.isEnabled()) {
                writeWatermarkState.onDequeued(enqueuedBytes);
            }
        }

        private IOException writeRingFull() {
            return new IOException("Cannot queue a write on IOSession " + id + ": the write ring is full and writing "
                    + "what it holds did not free it, the peer is not reading");
        }

        private boolean declineSendOnIOThread(ByteBuffer message, MessageSentCallback<?> messageSentCallback, Object messageSendingContext,
                                              CompletableFuture<?> writeFuture, boolean ioBufferPoolByteBuffer) {
            return false;
        }

        private boolean sendOnIOThread(ByteBuffer message, MessageSentCallback<?> messageSentCallback, Object messageSendingContext,
                                       CompletableFuture<?> writeFuture, boolean ioBufferPoolByteBuffer) {
            if (paused) {
                // a paused session puts nothing on the socket, and the selector is not what stops this write: queueing
                // it is, and it leaves on resume
                return false;
            }
            int bytesToEnqueue = message.position();
            pendingWrite.translate(message, messageSentCallback, messageSendingContext, ioBufferPoolByteBuffer, writeFuture,
                    activeIOStats.getTimeInNanos(IOStats.Operation.IO_MESSAGE_WRITE), bytesToEnqueue);

            if (writeWatermarkState.isEnabled()) {
                writeWatermarkState.onEnqueued(bytesToEnqueue);
            }
            try {
                writeBufferOut(pendingWrite, false, activeIOStats.getTimeInNanos(IOStats.Operation.IO_SOCKET_WRITE));
            } catch (IOException ex) {
                // writeBufferOut has told the caller already: send() is not declared to throw, so unlike the write
                // cycle this one has nowhere to rethrow it to, and the cleanup below is the whole of what is left
            } finally {
                if (!isFullyWritten(message)) {
                    registerWriteOperationIfNeeded();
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
            return true;
        }
    }
}