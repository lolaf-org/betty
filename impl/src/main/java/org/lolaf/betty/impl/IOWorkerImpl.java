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

import lombok.Getter;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.BaseBuilder;
import org.lolaf.betty.api.ClientBuilder;
import org.lolaf.betty.api.RemoteSessionsFilter;
import org.lolaf.betty.api.ServerBuilder;
import org.lolaf.betty.api.io.IOBufferPool;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.settings.SSLSettings;
import org.lolaf.betty.api.ss.SelectStrategy;
import org.lolaf.betty.api.stats.IOWorkerStats;
import org.lolaf.ringos.clib.CLibraryApi;
import org.lolaf.ringos.idling.BackoffIdleStrategy;
import org.lolaf.ringos.idling.RetryStrategy;
import org.lolaf.ringos.rb.RingBuffer;
import org.lolaf.ringos.rb.RingBufferFactory;

import javax.net.ssl.SSLHandshakeException;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

@Slf4j
class IOWorkerImpl implements IOWorker {

    private static final long RECEIVE_TIME_NOT_TAKEN = 0L;
    // a power of two, as the ring buffer requires; offering to a full queue blocks, so it bounds a burst of commands
    private static final int PENDING_COMMANDS_CAPACITY = Integer.getInteger("IOWorker.pending.commands.capacity", 16);
    private static final ThreadLocal<Boolean> IO_WORKER_THREAD = ThreadLocal.withInitial(() -> Boolean.FALSE);
    // the IO thread is the queue's only consumer: waiting for room on its own queue would wait for itself
    private static final RetryStrategy NO_RETRY = new RetryStrategy() {
        @Override
        public void reset() {
        }

        @Override
        public boolean awaitRetry() {
            return false;
        }
    };
    private final AtomicBoolean running;
    @Getter
    private final String name;
    @Getter
    private final String group;
    private final Set<IOSessionImpl> registeredSessions;
    private final SelectStrategy selectStrategy;
    private final IOWorkersGroupSettings ioWorkersGroupSettings;
    private final Consumer<SelectionKey> selectKeyConsumer;
    private final IOWorkerStats ioWorkerStatistics;
    private final Runnable statsTask;
    private final Map<IOSession, RingBufferStates> ioSessionRingBufferStates;
    private final Thread ioWorkerThread;
    private final ExponentialMovingAverage loadEma;
    private final RingBuffer<IOWorkerCommand> pendingCommands;
    // a burst of commands, such as a flood of new connections, still leaves the registered sessions their IO
    private final int commandsPerCycle;
    // only ever used under the pendingCommands lock, so by one thread at a time
    private final RetryStrategy commandsRetryStrategy;
    private final IOThreadPinning ioThreadPinning;
    private final AtomicReference<Integer> requestedCpu;
    @Getter
    private Selector selector;
    private Selector optimizedSelector;
    private boolean trackReceiveTime;
    private long localReceiveTime;
    private long acceptCpuTimeInNanos;
    private long connectCpuTimeInNanos;
    private int selectedKeysCounter;
    private int pendingHandshakesCount;
    private volatile boolean enabledStatistics;
    private volatile boolean hasPendingCommands;
    private volatile boolean commandsClosed;
    private Runnable selectorWakeupIfNeeded;

    IOWorkerImpl(String name, IOWorkersGroupSettings ioWorkersGroupSettings, IOWorkersGroupSettings.IOThreadGroup threadGroup) {
        this(name, ioWorkersGroupSettings, threadGroup, PENDING_COMMANDS_CAPACITY);
    }

    IOWorkerImpl(String name, IOWorkersGroupSettings ioWorkersGroupSettings, IOWorkersGroupSettings.IOThreadGroup threadGroup,
                 int commandsPerCycle) {
        this.commandsPerCycle = commandsPerCycle;
        this.registeredSessions = Collections.synchronizedSet(new HashSet<>());
        this.name = "IO-worker-" + name;
        this.group = threadGroup.getName();
        this.running = new AtomicBoolean(false);
        this.selectStrategy = threadGroup.getSelectStrategy().forIOThread();
        this.ioWorkersGroupSettings = ioWorkersGroupSettings;
        this.selectKeyConsumer = this::onSelectionKey;
        this.ioWorkerStatistics = ioWorkersGroupSettings.getIoWorkerStatisticsProvider().get(this);
        boolean loadBalancerRequiresLoadComputation = ioWorkersGroupSettings.getIoWorkerLoadBalancer().requiresIOWorkersLoadComputation();
        this.enabledStatistics = ioWorkerStatistics.enabledByDefault();
        this.loadEma = loadBalancerRequiresLoadComputation
                ? ExponentialMovingAverage.fromTimeWindow(ioWorkersGroupSettings.getWorkersLoadEMATimeWindow(), ioWorkerStatistics.getStatsResolution()) : null;
        this.statsTask = this::runStats;
        this.ioSessionRingBufferStates = new ConcurrentHashMap<>();
        this.pendingCommands = RingBufferFactory.build(RingBufferFactory.AccessType.SINGLE_CONSUMER_MULTI_PRODUCER, PENDING_COMMANDS_CAPACITY, IOWorkerCommand::new);
        this.commandsRetryStrategy = RetryStrategy.idlingWhile(new BackoffIdleStrategy(), () -> !commandsClosed);
        this.ioThreadPinning = new IOThreadPinning(CLibraryApi::get);
        this.requestedCpu = new AtomicReference<>();
        ioWorkerThread = threadGroup.getThreadFactory().newThread(this::runLoop);
        ioWorkerThread.setName(this.name);
        ioWorkerThread.setDaemon(true);
        ioWorkerThread.setUncaughtExceptionHandler((t, e) -> log.error("CRITICAL: uncaught exception in IO Thread {}", t.getName(), e));
    }

    static boolean isIOWorkerThread() {
        return IO_WORKER_THREAD.get();
    }

    @Override
    public double getLoad() {
        if (loadEma == null) {
            throw new IllegalStateException("Worker load calculation is not enabled");
        }
        return loadEma.getEma();
    }

    /**
     * Both buffer-full callbacks are invoked from whichever thread is producing into the session ring buffers, not
     * from this worker's thread, and they race with the {@code put}/{@code remove} the migration does: a session being
     * handed over to another worker has no state here between the detach and the attach. Missing the notification is
     * harmless, it only feeds a statistic, whereas dereferencing the missing entry throws inside the producer's
     * blocking offer and kills the writing thread mid-send.
     */
    private void onIOSessionTasksBufferFull(IOSession ioSession) {
        RingBufferStates states = ioSessionRingBufferStates.get(ioSession);
        if (states != null) {
            states.getTasksBufferFull().set(true);
        }
    }

    private void onIOSessionWritesBufferFull(IOSession ioSession) {
        RingBufferStates states = ioSessionRingBufferStates.get(ioSession);
        if (states != null) {
            states.getWritesBufferFull().set(true);
        }
    }

    void toggleIoWorkerStats(boolean enable) {
        if (enable && enabledStatistics || !enable && !enabledStatistics) {
            // nothing to do
            return;
        }
        enabledStatistics = enable;
        if (isLoadMeasured()) {
            // already collecting, and the load balancer needs it to go on
            return;
        }
        if (enable) {
            resetStatsCounters();
            IOStatsScheduler.getInstance().register(statsTask, ioWorkerStatistics.getStatsResolution());
        } else {
            IOStatsScheduler.getInstance().unregister(statsTask);
        }
        synchronized (registeredSessions) {
            registeredSessions.forEach(s -> s.onIOWorkerStatsEnabled(enable));
        }
    }

    private boolean isLoadMeasured() {
        return loadEma != null;
    }

    private boolean isCollectingStatistics() {
        return enabledStatistics || isLoadMeasured();
    }

    private void resetStatsCounters() {
        acceptCpuTimeInNanos = connectCpuTimeInNanos = selectedKeysCounter = 0;
    }

    @Override
    public IOWorkerImpl start() throws StartStopException {
        if (running.getAndSet(true)) {
            return this;
        }
        try {
            if (ioWorkersGroupSettings.isOptimizedSelector()) {
                SelectorOptimizer.SelectorPair st = SelectorOptimizer.openSelector(ioWorkersGroupSettings.getSelectorProvider(), this);
                selector = st.getSelector();
                optimizedSelector = st.getOptimizedSelector();
            } else {
                selector = ioWorkersGroupSettings.getSelectorProvider().openSelector();
                optimizedSelector = selector;
            }
            FileDescriptorBoxingCheck.check(selector);
            this.selectorWakeupIfNeeded = selectStrategy.wakeupAction(selector);
        } catch (IOException ex) {
            throw new StartStopException(ex);
        }
        ioWorkerThread.start();
        if (isCollectingStatistics()) {
            resetStatsCounters();
            IOStatsScheduler.getInstance().register(statsTask, ioWorkerStatistics.getStatsResolution());
        }
        return this;
    }

    Class<? extends Thread> getIOWorkerThreadsClass() {
        return ioWorkerThread.getClass();
    }

    @Override
    public boolean isStarted() {
        return running.get();
    }

    boolean isThreadAlive() {
        return ioWorkerThread.isAlive();
    }

    /**
     * Returns only once this worker's thread is dead. The stop deadline param has no effect
     */
    @Override
    public IOWorkerImpl stop(org.lolaf.ringos.Deadline stopDeadline) {
        if (!running.getAndSet(false)) {
            return this;
        }
        if (isCollectingStatistics()) {
            IOStatsScheduler.getInstance().unregister(statsTask);
        }
        if (selectorWakeupIfNeeded != null) {
            // a strategy that parks in select() would otherwise only notice the stop on the next readiness event
            selectorWakeupIfNeeded.run();
        }
        awaitIOWorkerThreadDeath();
        registeredSessions.clear();
        try {
            selector.close();
        } catch (IOException e) {
            log.error("Failed to close selector", e);
        }
        selector = null;
        return this;
    }

    private void awaitIOWorkerThreadDeath() {
        if (isThreadAlive()) {
            if (Thread.currentThread() == ioWorkerThread) {
                log.error("IO worker thread {} is stopping itself from within its own thread, abnormal", getName());
                return;
            }
            try {
                ioWorkerThread.interrupt();
                ioWorkerThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public int getRegisteredSessionsCount() {
        return registeredSessions.size();
    }

    @Override
    public List<IOSession> getRegisteredSessions() {
        synchronized (registeredSessions) {
            return List.copyOf(registeredSessions);
        }
    }

    @Override
    public CompletableFuture<Void> migrateIOSession(IOSession session, IOWorker target) {
        if (!getRegisteredSessions().contains(session)) {
            return CompletableFuture.failedFuture(new IllegalStateException("Session " + session + " is not registered"));
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        if (!submitMigration(CommandType.DETACH, (IOSessionImpl) session, (IOWorkerImpl) target, future)) {
            future.completeExceptionally(commandsClosed ? stoppedException()
                    : new IllegalStateException("IO worker " + name + " has too many pending commands to migrate from its own IO thread"));
        }
        return future;
    }

    private boolean submitMigration(CommandType type, IOSessionImpl session, IOWorkerImpl otherWorker, CompletableFuture<Void> future) {
        synchronized (pendingCommands) {
            if (commandsClosed || !pendingCommands.offerRetrying(IOWorkerCommand::translateMigration, type, otherWorker, session, future, commandsRetryStrategy())) {
                return false;
            }
        }
        signalPendingCommands();
        return true;
    }

    /**
     * Disconnects the session on this worker's next cycle whatever its socket's state: a disconnection queued behind
     * its writes waits for the socket to take them, which a peer that stopped reading never lets happen.
     *
     * @param disconnection counted down once the session is disconnected
     * @return false when the command queue refused it, the worker stopping or its queue full
     */
    boolean submitDisconnection(IOSessionImpl session, CountDownLatch disconnection) {
        synchronized (pendingCommands) {
            if (commandsClosed || !pendingCommands.offerRetrying(IOWorkerCommand::translateDisconnection, session, disconnection,
                    commandsRetryStrategy())) {
                return false;
            }
        }
        signalPendingCommands();
        return true;
    }

    /**
     * Has the IO thread move itself to a CPU, unless that is what was last asked and it was not refused.
     *
     * @param cpu the CPU to run on, or null for the CPUs the thread started with
     */
    void requestCpu(Integer cpu) {
        Integer previousCpu = requestedCpu.get();
        if (Objects.equals(cpu, previousCpu)) {
            return;
        }
        // before submitting: the IO thread clears it when the CPU is refused
        requestedCpu.set(cpu);
        if (!submitPinning(cpu)) {
            requestedCpu.set(previousCpu);
        }
    }

    private boolean submitPinning(Integer cpu) {
        synchronized (pendingCommands) {
            if (commandsClosed || !pendingCommands.offerRetrying(IOWorkerCommand::translatePinning, cpu, commandsRetryStrategy())) {
                return false;
            }
        }
        signalPendingCommands();
        return true;
    }

    private boolean submitRegistration(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) {
        synchronized (pendingCommands) {
            if (commandsClosed || !pendingCommands.offerRetrying(IOWorkerCommand::translateRegistration, clientSession, socket, baseBuilder, commandsRetryStrategy())) {
                return false;
            }
        }
        signalPendingCommands();
        return true;
    }

    private boolean submitConnection(SocketChannel socket, InetSocketAddress address, ClientBuilder clientBuilder) {
        synchronized (pendingCommands) {
            if (commandsClosed || !pendingCommands.offerRetrying(IOWorkerCommand::translateConnection, socket, address, clientBuilder, commandsRetryStrategy())) {
                return false;
            }
        }
        signalPendingCommands();
        return true;
    }

    private RetryStrategy commandsRetryStrategy() {
        return Thread.currentThread() == ioWorkerThread ? NO_RETRY : commandsRetryStrategy;
    }

    private void signalPendingCommands() {
        hasPendingCommands = true;
        if (selectorWakeupIfNeeded != null) {
            selectorWakeupIfNeeded.run();
        }
    }

    private IllegalStateException stoppedException() {
        return new IllegalStateException("IO worker " + name + " is stopped");
    }

    private void onIOWorkerCommand(IOWorkerCommand cmd) {
        try {
            switch (cmd.type) {
                case REGISTER:
                    registerInternal(cmd.clientSession, cmd.socket, cmd.baseBuilder);
                    break;
                case CONNECT:
                    connectInternal(cmd.socket, cmd.address, (ClientBuilder) cmd.baseBuilder);
                    break;
                case DETACH:
                    handleDetach(cmd);
                    break;
                case ATTACH:
                    handleAttach(cmd);
                    break;
                case DISCONNECT:
                    handleDisconnect(cmd);
                    break;
                case PIN:
                    if (!ioThreadPinning.pinTo(cmd.cpu)) {
                        requestedCpu.compareAndSet(cmd.cpu, null);
                    }
                    break;
                default:
                    throw new IllegalStateException("Unhandled command " + cmd.type);
            }
        } catch (Exception t) {
            if (cmd.resultFuture != null) {
                cmd.resultFuture.completeExceptionally(t);
            } else if (cmd.socket != null) {
                log.error("Failed to register socket {} on {}", cmd.socket, name, t);
                closeQuietly(cmd.socket);
            } else {
                log.error("Failed to run {} on {}", cmd.type, name, t);
            }
        } finally {
            cmd.clean();
        }
    }

    private void onIOWorkerCommandAfterStop(IOWorkerCommand cmd) {
        try {
            switch (cmd.type) {
                case REGISTER:
                case CONNECT:
                    closeQuietly(cmd.socket);
                    break;
                case DETACH:
                    // the session is still registered here: stopRegisteredSessions closes it next
                    cmd.resultFuture.completeExceptionally(stoppedException());
                    break;
                case ATTACH:
                    cmd.resultFuture.completeExceptionally(stoppedException());
                    returnToOrigin(cmd.session, cmd.otherWorker);
                    break;
                case DISCONNECT:
                    // the session is still registered here: stopRegisteredSessions closes it next
                    cmd.disconnection.countDown();
                    break;
                case PIN:
                    break;
                default:
                    throw new IllegalStateException("Unhandled command " + cmd.type);
            }
        } finally {
            cmd.clean();
        }
    }

    private void returnToOrigin(IOSessionImpl session, IOWorkerImpl origin) {
        if (!origin.submitMigration(CommandType.ATTACH, session, this, new CompletableFuture<>())) {
            log.error("IOSession {} lost both its IO workers during a migration, closing it", session.getId());
            session.closeNeverConnected();
        }
    }

    private void closeQuietly(SocketChannel socket) {
        try {
            socket.close();
        } catch (IOException e) {
            log.info("Failed to close socket {} on IO worker {}", socket, name, e);
        }
    }

    private void handleDetach(IOWorkerCommand command) throws IOException {
        IOSessionImpl session = command.session;
        session.detachFromIOWorker();
        // Flush cancelled key from this selector before the channel is re-registered elsewhere.
        selector.selectNow();
        registeredSessions.remove(session);
        ioSessionRingBufferStates.remove(session);
        computeTrackReceiveTime();
        if (!command.otherWorker.submitMigration(CommandType.ATTACH, session, this, command.resultFuture)) {
            attach(session);
            command.resultFuture.completeExceptionally(command.otherWorker.stoppedException());
        }
    }

    private void handleDisconnect(IOWorkerCommand command) {
        if (registeredSessions.contains(command.session)) {
            command.session.flushThenDisconnect(command.disconnection);
        } else {
            // migrating: only the session's own queue follows it to its next worker
            command.session.queueDisconnection(command.disconnection);
        }
    }

    private void handleAttach(IOWorkerCommand command) throws IOException {
        attach(command.session);
        command.resultFuture.complete(null);
    }

    private void attach(IOSessionImpl session) throws IOException {
        session.attachToIOWorker(selector, selectStrategy, this::onSessionStopped, this::onIOSessionTasksBufferFull,
                this::onIOSessionWritesBufferFull, this.ioWorkerThread, this);
        registeredSessions.add(session);
        ioSessionRingBufferStates.put(session, new RingBufferStates());
        computeTrackReceiveTime();
        log.info("IOSession {} has been attached to IOWorker {}", session.getId(), this.getName());
        session.onAttached();
    }

    /**
     * Moves a session whose handshake just completed here to the worker it was accepted for. Never waits: called on
     * this worker's IO thread, so a full command queue refuses and the session stays here.
     */
    boolean handOff(IOSessionImpl session, IOWorkerImpl target) {
        return submitMigration(CommandType.DETACH, session, target, new CompletableFuture<>());
    }

    private void runLoop() {
        IO_WORKER_THREAD.set(Boolean.TRUE);
        try {
            selectUntilStopped();
        } finally {
            // also on an Error: a session's disconnection only ever runs on its IO thread, so this is its last chance
            closeCommands();
            // outside the lock: returning a session to its origin takes that worker's lock
            while (pendingCommands.poll(this::onIOWorkerCommandAfterStop)) {
                // drain
            }
            closePendingConnections();
            stopRegisteredSessions();
        }
    }

    private void closeCommands() {
        // set before taking the lock: a producer retrying on a full queue holds it until it sees the flag
        commandsClosed = true;
        synchronized (pendingCommands) {
            // waits out a producer that read the flag before it was set, so its command is in the queue for the drain
        }
    }

    private void closePendingConnections() {
        // closing the selector deregisters a socket but leaves it open
        for (SelectionKey key : selector.keys()) {
            if (key.attachment() instanceof ClientBuilder) {
                closeQuietly((SocketChannel) key.channel());
            }
        }
    }

    private void stopRegisteredSessions() {
        List<IOSessionImpl> sessions;
        synchronized (registeredSessions) {
            sessions = List.copyOf(registeredSessions);
        }
        for (IOSessionImpl session : sessions) {
            try {
                session.stop(org.lolaf.ringos.Deadline.immediate());
            } catch (RuntimeException ex) {
                log.error("Failed to stop IOSession {} on IO worker {} exit", session.getId(), name, ex);
            }
        }
    }

    private void selectUntilStopped() {
        // on the IO thread and before the first select: an idle strategy that narrows the OS timer slack sets it on
        // whichever thread calls it, so this is the only place that can do it for the thread that will park
        selectStrategy.assignToThread(Thread.currentThread());
        log.info("IO Worker thread {} started", Thread.currentThread().getName());
        while (running.get()) {
            try {
                selectedKeysCounter += selectStrategy.select(optimizedSelector, selectKeyConsumer);
            } catch (IOException ex) {
                log.error("CRITICAL: IOException occurred in IO thread {}", ioWorkerThread.getName(), ex);
            }
            if (hasPendingCommands) {
                hasPendingCommands = false;
                runPendingCommands();
            }
            if (trackReceiveTime) {
                localReceiveTime = RECEIVE_TIME_NOT_TAKEN;
            }
            if (pendingHandshakesCount > 0) {
                // a peer that connects and then says nothing produces no readiness events, so a handshake left
                // outstanding is only ever noticed by looking. Gated on the count so that a worker carrying no
                // handshake - which is every worker, almost all of the time - pays one field read for it.
                expireTimedOutHandshakes();
            }
        }
        // must do a last select now to cleanly close all incoming socket and acceptors bound to the selector
        try {
            optimizedSelector.selectNow(selectKeyConsumer);
        } catch (IOException e) {
            log.info("Failed to call Selector selectNow to finalize IOWorker", e);
        }
        log.info("IO Worker thread {} stopped", Thread.currentThread().getName());
    }

    private void runPendingCommands() {
        for (int i = 0; i < commandsPerCycle; i++) {
            if (!pendingCommands.poll(this::onIOWorkerCommand)) {
                return;
            }
        }
        // the rest waits for the next cycle, which must not park on it
        signalPendingCommands();
    }

    private void runStats() {
        IOWorkerStats reportedStatistics = enabledStatistics ? ioWorkerStatistics : IOWorkerStats.VoidIOWorkerStats.getInstance();
        synchronized (registeredSessions) {
            AtomicLong totalCpuTimeTakenInNanos = new AtomicLong();
            registeredSessions.forEach(s -> {
                long statsTime = System.currentTimeMillis();
                statsTime -= statsTime % 1000;
                long localAcceptCpuTime = acceptCpuTimeInNanos;
                long localConnectCpuTime = connectCpuTimeInNanos;
                int localSelectedKeysCounter = selectedKeysCounter;
                resetStatsCounters();
                reportedStatistics.onStatsCollectionStart(this, statsTime);
                IOSessionImpl.CpuTimeStats transferTo = s.onIOWorkerStats(new IOSessionImpl.CpuTimeStats());
                reportedStatistics.onReadCPUTimeTaken(this, s, transferTo.getReadCpuTimeInNanos());
                reportedStatistics.onWriteCPUTimeTaken(this, s, transferTo.getWriteCpuTimeInNanos());
                reportedStatistics.onTasksCPUTimeTaken(this, s, transferTo.getTasksCpuTimeInNanos());
                reportedStatistics.onAcceptCPUTimeTaken(this, localAcceptCpuTime);
                reportedStatistics.onConnectCPUTimeTaken(this, localConnectCpuTime);
                reportedStatistics.onSelectedKeysCount(this, localSelectedKeysCounter);
                RingBufferStates ioSessionRingBufferState = ioSessionRingBufferStates.get(s);
                if (ioSessionRingBufferState != null) {
                    if (ioSessionRingBufferState.getWritesBufferFull().getAndSet(false)) {
                        reportedStatistics.onSessionWritesRingBufferFull(this, s);
                    }
                    if (ioSessionRingBufferState.getTasksBufferFull().getAndSet(false)) {
                        reportedStatistics.onSessionTasksRingBufferFull(this, s);
                    }
                }
                if (isLoadMeasured()) {
                    totalCpuTimeTakenInNanos.getAndAdd(localAcceptCpuTime
                            + localConnectCpuTime
                            + transferTo.getReadCpuTimeInNanos()
                            + transferTo.getWriteCpuTimeInNanos()
                            + transferTo.getTasksCpuTimeInNanos());
                }
                reportedStatistics.onStatsCollectionEnd(this);
            });
            if (isLoadMeasured()) {
                loadEma.update(TimeUnit.NANOSECONDS.toMicros(totalCpuTimeTakenInNanos.get()));
            }
        }
    }

    private void onSelectionKey(SelectionKey key) {
        if (trackReceiveTime && localReceiveTime == RECEIVE_TIME_NOT_TAKEN) {
            localReceiveTime = System.nanoTime();
        }
        if (!key.isValid()) {
            log.info("Skipping invalid key {}", key);
            return;
        }
        try {
            processSelectionKey(key);
        } catch (CancelledKeyException ex) {
            // can happen when stopping the session
            if (key.attachment() instanceof IOSessionImpl) {
                IOSessionImpl ioSession = ((IOSessionImpl) key.attachment());
                if (ioSession.isStarted()) {
                    log.error("Key is cancelled with still started session");
                }
            }
            log.debug("Key is cancelled");
        } catch (Exception ex) {
            if (key.attachment() instanceof IOSessionImpl) {
                IOSessionImpl ioSession = (IOSessionImpl) key.attachment();
                // clean socket close will trigger an EOFException
                if (!(ex instanceof EOFException)) {
                    ioSession.getIoEventsListener().onError(ioSession, ex);
                }
                // important give no deadline or it will try to flush messages still in buffer
                // however here we have a terminal an IO error
                ioSession.stop(org.lolaf.ringos.Deadline.immediate());
            } else {
                log.error("Unexpected error occurred", ex);
            }
        }
    }

    private void processSelectionKey(SelectionKey key) throws IOException {
        if (key.isReadable()) {
            ((IOSessionImpl) key.attachment()).onOperationRead(localReceiveTime);
        } else if (key.isWritable()) {
            ((IOSessionImpl) key.attachment()).onOperationWrite();
        } else if (key.isConnectable()) {
            connectIOSession(key);
        } else if (key.isAcceptable()) {
            acceptIOSession(key);
        }
    }

    private void connectIOSession(SelectionKey key) {
        long startTime = System.nanoTime();
        SocketChannel socket = (SocketChannel) key.channel();
        BaseBuilder baseBuilder = (BaseBuilder) key.attachment();
        try {
            if (log.isDebugEnabled()) {
                log.debug("IOSession connect {} {}:{}:{}", socket.getRemoteAddress(), socket.isConnected(), socket.isOpen(), socket.isConnectionPending());
            }
            if (socket.isConnectionPending()) {
                socket.finishConnect();
                registerInternal(true, socket, baseBuilder);
            }
        } catch (IOException e) {
            onConnectionFailed(socket, baseBuilder, e);
        }
        connectCpuTimeInNanos += System.nanoTime() - startTime;
    }

    private void connectInternal(SocketChannel socket, InetSocketAddress address, ClientBuilder clientBuilder) {
        try {
            socket.configureBlocking(false);
            if (socket.connect(address)) {
                registerInternal(true, socket, clientBuilder);
            } else {
                socket.register(selector, SelectionKey.OP_CONNECT, clientBuilder);
            }
        } catch (IOException | RuntimeException e) {
            onConnectionFailed(socket, clientBuilder, e);
        }
    }

    private void onConnectionFailed(SocketChannel socket, BaseBuilder baseBuilder, Exception e) {
        log.debug("Connecting socket {} failed on IO worker {}", socket, name, e);
        closeQuietly(socket);
        baseBuilder.getIoEventsListener().onDisconnected(null);
    }

    private void acceptIOSession(SelectionKey key) throws IOException {
        long startTime = System.nanoTime();
        SocketChannel socket = ((ServerSocketChannel) key.channel()).accept();
        AcceptedConnections connections = (AcceptedConnections) key.attachment();
        if (socket != null) {
            if (connections.admit(socket)) {
                dispatchAccepted(socket, connections.getServerBuilder());
            } else {
                closeQuietly(socket);
            }
        }
        acceptCpuTimeInNanos += System.nanoTime() - startTime;
    }

    private void dispatchAccepted(SocketChannel socket, ServerBuilder serverBuilder) throws IOException {
        IOWorker target = serverBuilder.getIoWorkersGroup().getNext(socket);
        if (target != this && serverBuilder.getServerSSLSettings() != null && serverBuilder.getAcceptorIoWorkerGroup() != null) {
            // a dedicated acceptor runs the handshake and the session moves once it is done, sparing the target's
            // other sessions; without one, this worker serves sessions too and the handshake belongs on the target
            registerInternal(false, socket, serverBuilder, (IOWorkerImpl) target);
        } else {
            try {
                target.register(false, socket, serverBuilder);
            } catch (IOException e) {
                log.error("Failed to register accepted socket {} on {}", socket, target.getName(), e);
                closeQuietly(socket);
            }
        }
    }

    @Override
    public void connect(SocketChannel socket, InetSocketAddress address, ClientBuilder clientBuilder) throws IOException {
        if (Thread.currentThread() == ioWorkerThread) {
            connectInternal(socket, address, clientBuilder);
            return;
        }
        if (!running.get() || !submitConnection(socket, address, clientBuilder)) {
            throw new IOException("IO worker " + name + " is not running");
        }
    }

    @Override
    public void register(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) throws IOException {
        if (Thread.currentThread() == ioWorkerThread) {
            registerInternal(clientSession, socket, baseBuilder);
            return;
        }
        if (!running.get() || !submitRegistration(clientSession, socket, baseBuilder)) {
            throw new IOException("IO worker " + name + " is not running");
        }
    }

    /**
     * Closes any secure session whose handshake has run out of time. Kept off the run loop's normal path by
     * {@link #pendingHandshakesCount}, and iterating under the monitor as every other traversal of
     * {@link #registeredSessions} does - it is a synchronized set, which makes single operations atomic and leaves
     * iteration to the caller.
     */
    private void expireTimedOutHandshakes() {
        long nowInNanos = System.nanoTime();
        List<SecureIOSession> handshaking = null;
        synchronized (registeredSessions) {
            for (IOSessionImpl session : registeredSessions) {
                if (session instanceof SecureIOSession && ((SecureIOSession) session).isHandshaking()) {
                    if (handshaking == null) {
                        handshaking = new ArrayList<>();
                    }
                    handshaking.add((SecureIOSession) session);
                }
            }
        }
        // outside the monitor: expiring one closes it, which removes it from registeredSessions
        pendingHandshakesCount = handshaking == null ? 0 : handshaking.size();
        if (handshaking != null) {
            handshaking.forEach(session -> session.expireHandshakeIfTimedOut(nowInNanos));
        }
    }

    /**
     * Tells the run loop that a handshake is outstanding on this worker, so that it starts looking for expired ones.
     * Only ever raised here and recomputed by {@link #expireTimedOutHandshakes()}.
     */
    void onHandshakeStarted() {
        pendingHandshakesCount++;
    }

    private void registerInternal(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) throws IOException {
        registerInternal(clientSession, socket, baseBuilder, null);
    }

    private void registerInternal(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder,
                                  IOWorkerImpl handOffTarget) throws IOException {
        log.info("Registering socket {} connected to {}", socket, name);
        IOSessionImpl ioSession;
        try {
            socket.configureBlocking(false);
            ioSession = createIOSession(clientSession, socket, baseBuilder);
        } catch (IOException | RuntimeException e) {
            // no session owns the socket yet, and not every caller closes it
            closeQuietly(socket);
            throw e;
        }
        if (handOffTarget != null) {
            ((SecureIOSession) ioSession).handOffAfterHandshake(handOffTarget);
        }
        if (isCollectingStatistics()) {
            ioSession.onIOWorkerStatsEnabled(true);
        }
        try {
            if (ioSession.start(selector, selectStrategy, this::onSessionStopped, this::onIOSessionTasksBufferFull,
                    this::onIOSessionWritesBufferFull, ioWorkerThread, this)) {
                if (!ioSession.isStarted()) {
                    // stopped from inside start, by a failed TLS handshake or a stop() in onConnected: already cleaned up
                    return;
                }
                registeredSessions.add(ioSession);
                ioSessionRingBufferStates.put(ioSession, new RingBufferStates());
                computeTrackReceiveTime();
                if (ioSession instanceof SecureIOSession && ((SecureIOSession) ioSession).isHandshaking()) {
                    onHandshakeStarted();
                }
            } else {
                ioSession.getIoEventsListener().onSessionRejected(ioSession);
                ioSession.closeNeverConnected();
            }
        } catch (IOException ex) {
            if (ex instanceof SSLHandshakeException) {
                ioSession.getIoEventsListener().onFailedSSLHandshake(ioSession, (SSLHandshakeException) ex);
            } else {
                ioSession.getIoEventsListener().onError(ioSession, ex);
            }
            ioSession.closeNeverConnected();
        }
    }

    private IOSessionImpl createIOSession(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) {
        RemoteSessionsFilter remoteSessionsFilter = (s, cert) -> true;
        SSLSettings sslSetting;
        IOBufferPool sharedIOBufferPool = null;
        if (baseBuilder instanceof ServerBuilder) {
            ServerBuilder serverBuilder = ((ServerBuilder) baseBuilder);
            sharedIOBufferPool = SharedIOBufferPoolInstanceRegistry.getInstance().getPool(baseBuilder.getId());
            remoteSessionsFilter = serverBuilder.getRemoteSessionsFilter();
            sslSetting = serverBuilder.getServerSSLSettings();
        } else {
            sslSetting = ((ClientBuilder) baseBuilder).getSSLSettings();
        }
        IOSettings ioSettingsForSession = baseBuilder.getIoEventsListener().getIOSettings((InetSocketAddress) socket.socket().getRemoteSocketAddress(), baseBuilder.getIoSettings());
        if (ioSettingsForSession == null) {
            ioSettingsForSession = baseBuilder.getIoSettings();
        }
        return sslSetting == null
                ? new IOSessionImpl(clientSession, socket, baseBuilder, ioSettingsForSession, remoteSessionsFilter, sharedIOBufferPool, ioWorkersGroupSettings)
                : new SecureIOSession(clientSession, socket, baseBuilder, ioSettingsForSession, remoteSessionsFilter, sharedIOBufferPool, ioWorkersGroupSettings);
    }

    private void onSessionStopped(IOSession ioSession) {
        registeredSessions.remove(ioSession);
        ioSessionRingBufferStates.remove(ioSession);
        computeTrackReceiveTime();
    }

    private void computeTrackReceiveTime() {
        synchronized (registeredSessions) {
            trackReceiveTime = registeredSessions.stream().anyMatch(IOSessionImpl::isTrackReceiveTime);
        }
    }

    @Override
    public String toString() {
        return name + ", sessionsCount=" + registeredSessions.size();
    }

    private enum CommandType {
        REGISTER, CONNECT, DETACH, ATTACH, DISCONNECT, PIN
    }

    @Value
    private static class RingBufferStates {
        AtomicBoolean writesBufferFull = new AtomicBoolean();
        AtomicBoolean tasksBufferFull = new AtomicBoolean();
    }

    private static final class IOWorkerCommand {
        private CommandType type;
        // the target of a DETACH, the origin of an ATTACH
        private IOWorkerImpl otherWorker;
        private IOSessionImpl session;
        private CompletableFuture<Void> resultFuture;
        private CountDownLatch disconnection;
        private boolean clientSession;
        private SocketChannel socket;
        private InetSocketAddress address;
        private BaseBuilder baseBuilder;
        private Integer cpu;

        void translatePinning(Integer cpu) {
            this.type = CommandType.PIN;
            this.cpu = cpu;
        }

        void translateMigration(CommandType type, IOWorkerImpl otherWorker, IOSessionImpl session, CompletableFuture<Void> resultFuture) {
            this.type = type;
            this.otherWorker = otherWorker;
            this.session = session;
            this.resultFuture = resultFuture;
        }

        void translateDisconnection(IOSessionImpl session, CountDownLatch disconnection) {
            this.type = CommandType.DISCONNECT;
            this.session = session;
            this.disconnection = disconnection;
        }

        void translateRegistration(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) {
            this.type = CommandType.REGISTER;
            this.clientSession = clientSession;
            this.socket = socket;
            this.baseBuilder = baseBuilder;
        }

        void translateConnection(SocketChannel socket, InetSocketAddress address, ClientBuilder clientBuilder) {
            this.type = CommandType.CONNECT;
            this.socket = socket;
            this.address = address;
            this.baseBuilder = clientBuilder;
        }

        void clean() {
            type = null;
            session = null;
            otherWorker = null;
            resultFuture = null;
            disconnection = null;
            socket = null;
            address = null;
            baseBuilder = null;
            cpu = null;
        }
    }
}