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

import javax.net.ssl.SSLHandshakeException;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

@Slf4j
class IOWorkerImpl implements IOWorker {

    private static final long RECEIVE_TIME_NOT_TAKEN = 0L;
    private static final int COMMANDS_PER_CYCLE = Integer.getInteger("IOWorker.commands.per.cycle", 16);
    private final AtomicBoolean running;
    @Getter
    private final String name;
    @Getter
    private final String group;
    private final Set<IOSessionImpl> registeredSessions;
    // IO thread only: a session stopped by another thread leaves it on the next cycle
    private final List<SecureIOSession> handshakingSessions;
    private final SelectStrategy selectStrategy;
    private final IOWorkersGroupSettings ioWorkersGroupSettings;
    private final Consumer<SelectionKey> selectKeyConsumer;
    private final IOWorkerStats ioWorkerStatistics;
    private final Runnable statsTask;
    @Getter(AccessLevel.PACKAGE)
    private final Thread ioWorkerThread;
    private final ExponentialMovingAverage loadEma;
    // unbounded: two IO threads, each waiting for room in the queue of the other, would never wake up
    private final Queue<IOWorkerCommand> pendingCommands;
    // a burst of commands, such as a flood of new connections, still leaves the registered sessions their IO
    private final int commandsPerCycle;
    private final SessionsWithQueuedWork sessionsWithQueuedWork;
    private final Consumer<IOSessionImpl> queuedWorkHandler;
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
    private volatile boolean enabledStatistics;
    private volatile boolean hasPendingCommands;
    private boolean commandsClosed;
    private volatile Runnable selectorWakeupIfNeeded;

    IOWorkerImpl(String name, IOWorkersGroupSettings ioWorkersGroupSettings, IOWorkersGroupSettings.IOThreadGroup threadGroup) {
        this(name, ioWorkersGroupSettings, threadGroup, COMMANDS_PER_CYCLE);
    }

    IOWorkerImpl(String name, IOWorkersGroupSettings ioWorkersGroupSettings, IOWorkersGroupSettings.IOThreadGroup threadGroup,
                 int commandsPerCycle) {
        this.commandsPerCycle = commandsPerCycle;
        this.registeredSessions = Collections.synchronizedSet(new HashSet<>());
        this.handshakingSessions = new ArrayList<>();
        this.name = "IO-worker-" + name;
        this.group = threadGroup.getName();
        this.running = new AtomicBoolean(false);
        this.selectStrategy = threadGroup.getSelectStrategy().forIOThread();
        this.ioWorkersGroupSettings = ioWorkersGroupSettings;
        this.selectKeyConsumer = this::onSelectionKey;
        this.ioWorkerStatistics = new FailSafeIOWorkerStats(ioWorkersGroupSettings.getIoWorkerStatisticsProvider().get(this));
        boolean loadBalancerRequiresLoadComputation = ioWorkersGroupSettings.getIoWorkerLoadBalancer().requiresIOWorkersLoadComputation();
        this.enabledStatistics = ioWorkerStatistics.enabledByDefault();
        this.loadEma = loadBalancerRequiresLoadComputation
                ? ExponentialMovingAverage.fromTimeWindow(ioWorkersGroupSettings.getWorkersLoadEMATimeWindow(), ioWorkerStatistics.getStatsResolution()) : null;
        this.statsTask = this::runStats;
        this.pendingCommands = new ConcurrentLinkedQueue<>();
        this.sessionsWithQueuedWork = new SessionsWithQueuedWork();
        this.queuedWorkHandler = this::handleQueuedWorkOf;
        this.ioThreadPinning = new IOThreadPinning(CLibraryApi::get);
        this.requestedCpu = new AtomicReference<>();
        this.selectorWakeupIfNeeded = IOWorkerImpl::noWakeup;
        ioWorkerThread = threadGroup.getThreadFactory().newThread(this::runLoop);
        ioWorkerThread.setName(this.name);
        ioWorkerThread.setDaemon(true);
        ioWorkerThread.setUncaughtExceptionHandler((t, e) -> log.error("CRITICAL: uncaught exception in IO Thread {}", t.getName(), e));
    }

    private static void noWakeup() {
        // the strategy never waits long enough to need one
    }

    @Override
    public double getLoad() {
        if (loadEma == null) {
            throw new IllegalStateException("Worker load calculation is not enabled");
        }
        return loadEma.getEma();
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
            registeredSessions.forEach(s -> s.onIOWorkerStatsEnabled(enable, isLoadMeasured()));
        }
    }

    boolean isLoadMeasured() {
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
            this.selectorWakeupIfNeeded = Objects.requireNonNullElse(selectStrategy.wakeupAction(selector), IOWorkerImpl::noWakeup);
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
     * Returns only once this worker's thread is dead, unless called from an IO thread: one never waits for itself, and an
     * interruption ends its wait for another. The stop deadline param has no effect
     */
    @Override
    public IOWorkerImpl stop(org.lolaf.ringos.Deadline stopDeadline) {
        if (!running.getAndSet(false)) {
            return this;
        }
        if (isCollectingStatistics()) {
            IOStatsScheduler.getInstance().unregister(statsTask);
        }
        // a strategy that parks in select() would otherwise only notice the stop on the next readiness event
        selectorWakeupIfNeeded.run();
        awaitIOWorkerThreadDeath();
        return this;
    }

    private void awaitIOWorkerThreadDeath() {
        if (isThreadAlive()) {
            if (Thread.currentThread() == ioWorkerThread) {
                log.error("IO worker thread {} is stopping itself from within its own thread, abnormal", getName());
                return;
            }
            ioWorkerThread.interrupt();
            joinIOWorkerThread();
        }
    }

    private void joinIOWorkerThread() {
        boolean interrupted = false;
        // two IO threads stopping each other's workers interrupt each other: waiting on would last for ever
        while (isThreadAlive() && !(interrupted && IOThreadContext.isIOThread())) {
            try {
                ioWorkerThread.join();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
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
        if (!submit(new Detachment((IOSessionImpl) session, (IOWorkerImpl) target, future))) {
            future.completeExceptionally(stoppedException());
        }
        return future;
    }

    private boolean submit(IOWorkerCommand command) {
        synchronized (pendingCommands) {
            if (commandsClosed) {
                return false;
            }
            pendingCommands.add(command);
        }
        signalPendingCommands();
        return true;
    }

    /**
     * Disconnects the session on this worker's next cycle whatever its socket's state: a disconnection queued behind
     * its writes waits for the socket to take them, which a peer that stopped reading never lets happen.
     *
     * @param disconnection counted down once the session is disconnected
     * @return false when the worker is stopping
     */
    boolean submitDisconnection(IOSessionImpl session, CountDownLatch disconnection) {
        return submit(new Disconnection(session, disconnection));
    }

    /**
     * Has the IO thread apply the session's last {@code pause} or {@code resume}, unless the session has left this worker:
     * the one that takes it applies it.
     *
     * @param applied counted down once there is nothing left to wait for
     * @return false when the worker is stopping
     */
    boolean submitPauseRequest(IOSessionImpl session, CountDownLatch applied) {
        return submit(new PauseRequest(session, applied));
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
        // before submitting: the IO thread corrects it when the CPU is refused
        requestedCpu.set(cpu);
        if (!submit(new Pinning(cpu))) {
            requestedCpu.set(previousCpu);
        }
    }

    private void signalPendingCommands() {
        hasPendingCommands = true;
        selectorWakeupIfNeeded.run();
    }

    private IllegalStateException stoppedException() {
        return new IllegalStateException("IO worker " + name + " is stopped");
    }

    private void run(IOWorkerCommand command) {
        try {
            command.run();
        } catch (Exception e) {
            command.onFailure(e);
        }
    }

    private boolean submitAttachment(IOSessionImpl session, IOWorkerImpl origin, CompletableFuture<Void> migration) {
        return submit(new Attachment(session, origin, migration));
    }

    private void onSocketRefused(SocketChannel socket, Exception e) {
        log.error("Failed to register socket {} on {}", socket, name, e);
        closeQuietly(socket);
    }

    private void closeQuietly(SocketChannel socket) {
        try {
            socket.close();
        } catch (IOException e) {
            log.info("Failed to close socket {} on IO worker {}", socket, name, e);
        }
    }

    private void attach(IOSessionImpl session) throws IOException {
        session.attachToIOWorker(this);
        addRegisteredSession(session);
        log.info("IOSession {} has been attached to IOWorker {}", session.getId(), this.getName());
        session.onAttached();
    }

    private void addRegisteredSession(IOSessionImpl session) {
        synchronized (registeredSessions) {
            // together, or statistics toggled in between would miss the session
            registeredSessions.add(session);
            session.onIOWorkerStatsEnabled(isCollectingStatistics(), isLoadMeasured());
        }
        computeTrackReceiveTime();
        watchHandshake(session);
        if (!session.isStarted()) {
            // its stop may have told the worker it came from, or this one before it was added
            onSessionStopped(session);
        }
    }

    /**
     * Moves a session whose handshake just completed here to the worker it was accepted for.
     *
     * @return false when this worker is stopping: the session stays here
     */
    boolean handOff(IOSessionImpl session, IOWorkerImpl target) {
        return submit(new Detachment(session, target, new CompletableFuture<>()));
    }

    private void runLoop() {
        IOThreadContext.attachToCurrentThread();
        try {
            selectUntilStopped();
        } finally {
            // also on an Error: a session's disconnection only ever runs on its IO thread, so this is its last chance
            try {
                disconnectEverything();
            } finally {
                registeredSessions.clear();
                closeSelector();
            }
        }
    }

    private void disconnectEverything() {
        closeCommands();
        // outside the lock: returning a session to its origin takes that worker's lock
        for (IOWorkerCommand command = pendingCommands.poll(); command != null; command = pendingCommands.poll()) {
            command.onWorkerStopped();
        }
        closePendingConnections();
        stopSessions();
        // nothing is selected from here on: a sender that has yet to see its session move passes the signal on itself
        selectorWakeupIfNeeded = this::signalNewWorkersOfMovedSessions;
        signalNewWorkersOfMovedSessions();
    }

    private void closeSelector() {
        try {
            selector.close();
        } catch (IOException e) {
            log.error("Failed to close selector", e);
        }
    }

    private void closeCommands() {
        // under the lock: a producer that read the flag before it was set has its command in the queue for the drain
        synchronized (pendingCommands) {
            commandsClosed = true;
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

    private void stopSessions() {
        // not registeredSessions: a session whose stop has begun may have left it, still waiting for its disconnection
        List<IOSessionImpl> sessions = selector.keys().stream()
                .map(SelectionKey::attachment)
                .filter(IOSessionImpl.class::isInstance)
                .map(IOSessionImpl.class::cast)
                .collect(Collectors.toList());
        for (IOSessionImpl session : sessions) {
            try {
                session.stop(org.lolaf.ringos.Deadline.immediate());
                // a stop already begun by another thread makes this one a no-op, and cannot reach this worker any more
                session.disconnectUnlessAlreadyDone();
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
            runPendingCommandsIfNeeded();
            expireTimedOutHandshakesIfNeeded();
            // last: the commands and handshakes above may queue work, and the next select must not park on it
            handleQueuedWork();
            if (trackReceiveTime) {
                localReceiveTime = RECEIVE_TIME_NOT_TAKEN;
            }
        }
        // must do a last select now to cleanly close all incoming socket and acceptors bound to the selector
        try {
            optimizedSelector.selectNow(selectKeyConsumer);
        } catch (IOException e) {
            log.info("Failed to call Selector selectNow to finalize IOWorker", e);
        }
        handleQueuedWork();
        log.info("IO Worker thread {} stopped", Thread.currentThread().getName());
    }

    /**
     * Called by any thread, once it has queued a message or a task for one of this worker's sessions.
     */
    void signalQueuedWork(SessionsWithQueuedWork.Entry sessionEntry) {
        if (sessionsWithQueuedWork.add(sessionEntry) && Thread.currentThread() != ioWorkerThread) {
            selectorWakeupIfNeeded.run();
        }
    }

    private void handleQueuedWork() {
        if (sessionsWithQueuedWork.isEmpty()) {
            return;
        }
        sessionsWithQueuedWork.drainTo(queuedWorkHandler);
        selectStrategy.onQueuedWorkDone();
        if (!sessionsWithQueuedWork.isEmpty()) {
            // a callback of the writes above queued more from this thread, and the next select must not park on it
            selectorWakeupIfNeeded.run();
        }
    }

    private void handleQueuedWorkOf(IOSessionImpl session) {
        if (!session.isOnSelector(selector)) {
            signalNewWorkerIfMoved(session);
            return;
        }
        try {
            session.handleQueuedWork();
        } catch (CancelledKeyException ex) {
            onCancelledKey(session);
        } catch (Exception ex) {
            onSessionFailure(session, ex);
        }
    }

    private void signalNewWorkersOfMovedSessions() {
        sessionsWithQueuedWork.drainTo(this::signalNewWorkerIfMoved);
    }

    /**
     * For a session that left this worker just as work was queued for it: its new worker may have handled its queue before
     * that work was in it. One still moving needs nothing, see {@link SessionQueue#signalIOThread()}.
     */
    private void signalNewWorkerIfMoved(IOSessionImpl session) {
        if (session.getOwnerWorker() != this) {
            session.getQueue().signalIOThread();
        }
    }

    private void runPendingCommandsIfNeeded() {
        if (!hasPendingCommands) {
            return;
        }
        hasPendingCommands = false;
        for (int i = 0; i < commandsPerCycle; i++) {
            IOWorkerCommand command = pendingCommands.poll();
            if (command == null) {
                return;
            }
            run(command);
        }
        // the rest waits for the next cycle, which must not park on it
        signalPendingCommands();
    }

    private void runStats() {
        IOWorkerStats reportedStatistics = enabledStatistics ? ioWorkerStatistics : IOWorkerStats.VoidIOWorkerStats.getInstance();
        long acceptCpuTime = acceptCpuTimeInNanos;
        long connectCpuTime = connectCpuTimeInNanos;
        int selectedKeys = selectedKeysCounter;
        resetStatsCounters();
        long statsTime = System.currentTimeMillis();
        reportedStatistics.onStatsCollectionStart(this, statsTime - statsTime % 1000);
        reportedStatistics.onAcceptCPUTimeTaken(this, acceptCpuTime);
        reportedStatistics.onConnectCPUTimeTaken(this, connectCpuTime);
        reportedStatistics.onSelectedKeysCount(this, selectedKeys);
        long sessionsCpuTime = reportSessions(reportedStatistics);
        reportedStatistics.onStatsCollectionEnd(this);
        if (isLoadMeasured()) {
            loadEma.update(TimeUnit.NANOSECONDS.toMicros(acceptCpuTime + connectCpuTime + sessionsCpuTime));
        }
    }

    private long reportSessions(IOWorkerStats reportedStatistics) {
        long totalCpuTime = 0;
        synchronized (registeredSessions) {
            for (IOSessionImpl session : registeredSessions) {
                ActiveCpuTimeStats cpuTimes = session.onIOWorkerStats(new ActiveCpuTimeStats());
                reportedStatistics.onReadCPUTimeTaken(this, session, cpuTimes.getReadCpuTimeInNanos());
                reportedStatistics.onWriteCPUTimeTaken(this, session, cpuTimes.getWriteCpuTimeInNanos());
                reportedStatistics.onTasksCPUTimeTaken(this, session, cpuTimes.getTasksCpuTimeInNanos());
                if (session.getAndClearWritesQueueFull()) {
                    reportedStatistics.onSessionWritesRingBufferFull(this, session);
                }
                if (session.getAndClearTasksQueueFull()) {
                    reportedStatistics.onSessionTasksRingBufferFull(this, session);
                }
                totalCpuTime += cpuTimes.getReadCpuTimeInNanos() + cpuTimes.getWriteCpuTimeInNanos() + cpuTimes.getTasksCpuTimeInNanos();
            }
        }
        return totalCpuTime;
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
                onCancelledKey((IOSessionImpl) key.attachment());
            }
        } catch (Exception ex) {
            if (key.attachment() instanceof IOSessionImpl) {
                onSessionFailure((IOSessionImpl) key.attachment(), ex);
            } else {
                log.error("Unexpected error occurred", ex);
            }
        }
    }

    private void onCancelledKey(IOSessionImpl ioSession) {
        if (ioSession.isStarted()) {
            log.error("Key is cancelled with still started session");
        }
        log.debug("Key is cancelled");
    }

    private void onSessionFailure(IOSessionImpl ioSession, Exception ex) {
        // clean socket close will trigger an EOFException
        if (!(ex instanceof EOFException)) {
            ioSession.getIoEventsListener().onError(ioSession, ex);
        }
        // important give no deadline or it will try to flush messages still in buffer
        // however here we have a terminal an IO error
        ioSession.stop(org.lolaf.ringos.Deadline.immediate());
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
        if (!running.get() || !submit(new Connection(socket, address, clientBuilder))) {
            throw new IOException("IO worker " + name + " is not running");
        }
    }

    @Override
    public void register(boolean clientSession, SocketChannel socket, BaseBuilder baseBuilder) throws IOException {
        if (Thread.currentThread() == ioWorkerThread) {
            registerInternal(clientSession, socket, baseBuilder);
            return;
        }
        if (!running.get() || !submit(new Registration(clientSession, socket, baseBuilder))) {
            throw new IOException("IO worker " + name + " is not running");
        }
    }

    private void expireTimedOutHandshakesIfNeeded() {
        if (handshakingSessions.isEmpty()) {
            return;
        }
        // a peer that connects and then says nothing produces no readiness events: only looking finds it
        long nowInNanos = System.nanoTime();
        // backwards: a listener told of a timeout may open a connection, which adds its session at the end
        for (int i = handshakingSessions.size() - 1; i >= 0; i--) {
            SecureIOSession session = handshakingSessions.get(i);
            if (session.isHandshaking() && session.isStarted()) {
                session.expireHandshakeIfTimedOut(nowInNanos);
            } else {
                handshakingSessions.remove(i);
            }
        }
    }

    private void watchHandshake(IOSessionImpl session) {
        if (session instanceof SecureIOSession && ((SecureIOSession) session).isHandshaking()) {
            handshakingSessions.add((SecureIOSession) session);
        }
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
        try {
            if (ioSession.start(this)) {
                if (!ioSession.isStarted()) {
                    // stopped from inside start, by a failed TLS handshake or a stop() in onConnected: already cleaned up
                    return;
                }
                addRegisteredSession(ioSession);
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
                ? new IOSessionImpl(clientSession, socket, baseBuilder, ioSettingsForSession, remoteSessionsFilter, sharedIOBufferPool)
                : new SecureIOSession(clientSession, socket, baseBuilder, ioSettingsForSession, remoteSessionsFilter, sharedIOBufferPool);
    }

    void onSessionStopped(IOSessionImpl ioSession) {
        registeredSessions.remove(ioSession);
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

    /**
     * What another thread asks of this worker, always handled on the IO thread: {@link #run}, or
     * {@link #onWorkerStopped} instead once the worker no longer selects.
     */
    private interface IOWorkerCommand {

        void run() throws IOException;

        void onFailure(Exception e);

        void onWorkerStopped();
    }

    @RequiredArgsConstructor
    private final class Registration implements IOWorkerCommand {
        private final boolean clientSession;
        private final SocketChannel socket;
        private final BaseBuilder baseBuilder;

        @Override
        public void run() throws IOException {
            registerInternal(clientSession, socket, baseBuilder);
        }

        @Override
        public void onFailure(Exception e) {
            onSocketRefused(socket, e);
        }

        @Override
        public void onWorkerStopped() {
            closeQuietly(socket);
        }
    }

    @RequiredArgsConstructor
    private final class Connection implements IOWorkerCommand {
        private final SocketChannel socket;
        private final InetSocketAddress address;
        private final ClientBuilder clientBuilder;

        @Override
        public void run() {
            connectInternal(socket, address, clientBuilder);
        }

        @Override
        public void onFailure(Exception e) {
            onSocketRefused(socket, e);
        }

        @Override
        public void onWorkerStopped() {
            closeQuietly(socket);
        }
    }

    @RequiredArgsConstructor
    private final class Detachment implements IOWorkerCommand {
        private final IOSessionImpl session;
        private final IOWorkerImpl target;
        private final CompletableFuture<Void> migration;

        @Override
        public void run() throws IOException {
            session.detachFromIOWorker();
            // Flush cancelled key from this selector before the channel is re-registered elsewhere.
            selector.selectNow();
            registeredSessions.remove(session);
            handshakingSessions.remove(session);
            computeTrackReceiveTime();
            session.onDetached(target);
            if (!target.submitAttachment(session, IOWorkerImpl.this, migration)) {
                attach(session);
                migration.completeExceptionally(target.stoppedException());
            }
        }

        @Override
        public void onFailure(Exception e) {
            migration.completeExceptionally(e);
        }

        @Override
        public void onWorkerStopped() {
            // the session is still on this worker: stopSessions closes it next
            migration.completeExceptionally(stoppedException());
        }
    }

    @RequiredArgsConstructor
    private final class Attachment implements IOWorkerCommand {
        private final IOSessionImpl session;
        private final IOWorkerImpl origin;
        private final CompletableFuture<Void> migration;

        @Override
        public void run() throws IOException {
            attach(session);
            migration.complete(null);
        }

        @Override
        public void onFailure(Exception e) {
            migration.completeExceptionally(e);
        }

        @Override
        public void onWorkerStopped() {
            migration.completeExceptionally(stoppedException());
            session.onDetached(origin);
            if (!origin.submitAttachment(session, IOWorkerImpl.this, new CompletableFuture<>())) {
                log.error("IOSession {} lost both its IO workers during a migration, closing it", session.getId());
                session.closeNeverConnected();
            }
        }
    }

    @RequiredArgsConstructor
    private final class Disconnection implements IOWorkerCommand {
        private final IOSessionImpl session;
        private final CountDownLatch done;

        @Override
        public void run() {
            if (session.isOnSelector(selector)) {
                session.flushThenDisconnect(done);
            } else if (!session.submitDisconnectionToNextWorker(done)) {
                session.queueDisconnection(done);
            }
        }

        @Override
        public void onFailure(Exception e) {
            log.error("Failed to disconnect IOSession {} on IO worker {}", session.getId(), name, e);
            done.countDown();
        }

        @Override
        public void onWorkerStopped() {
            IOWorkerImpl.this.run(this);
        }
    }

    @RequiredArgsConstructor
    private final class PauseRequest implements IOWorkerCommand {
        private final IOSessionImpl session;
        private final CountDownLatch done;

        @Override
        public void run() {
            try {
                if (session.isOnSelector(selector)) {
                    session.applyPauseRequest();
                }
            } finally {
                done.countDown();
            }
        }

        @Override
        public void onFailure(Exception e) {
            log.error("Failed to pause or resume IOSession {} on IO worker {}", session.getId(), name, e);
        }

        @Override
        public void onWorkerStopped() {
            done.countDown();
        }
    }

    @RequiredArgsConstructor
    private final class Pinning implements IOWorkerCommand {
        private final Integer cpu;

        @Override
        public void run() {
            requestedCpu.compareAndSet(cpu, ioThreadPinning.pinTo(cpu));
        }

        @Override
        public void onFailure(Exception e) {
            log.error("Failed to pin IO worker {} to CPU {}", name, cpu, e);
        }

        @Override
        public void onWorkerStopped() {
            // the thread is ending
        }
    }
}
