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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.lolaf.betty.api.ClientBuilder;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWriter;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.settings.SSLSettings;
import org.lolaf.betty.api.ss.IdleStrategySelectStrategy;
import org.lolaf.betty.api.ss.WakeupSelectStrategy;
import org.lolaf.ringos.Deadline;
import org.lolaf.ringos.idling.*;

import javax.net.ssl.SSLHandshakeException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.Channel;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * {@link IOWorkerImpl} on its own: one worker, one socket pair, and the test thread acting as the peer. Nothing here
 * builds a {@link org.lolaf.betty.api.Client} or a {@link org.lolaf.betty.api.Server} - a session is registered
 * straight onto the worker, so what a test asserts is the worker's own behaviour rather than a connector's.
 *
 * <p>The contract most of these are about is what {@code stop()} promises: <b>when it returns, the IO thread is
 * dead</b>. Everything a caller does next - releasing buffers, freeing off-heap memory, unmapping a memory mapped
 * file - is unsafe while a thread can still deliver a read, and a caller handed back control has no way left to
 * defend itself. The stop deadline therefore governs the graceful part of the shutdown, not that final wait.
 */
class IOWorkerTest {

    /**
     * Deliberately generous, so that a stop waiting it out is unmistakable rather than a slow test.
     */
    private static final Duration GENEROUS_DEADLINE = Duration.ofSeconds(4);
    private static final int SMALL_SOCKET_BUFFER = 4096;

    private ServerSocketChannel peerListener;
    private SocketChannel peer;
    private SocketChannel registeredSocket;
    private IOWorkerImpl worker;
    private List<IOWorkerImpl> otherWorkers;
    private List<Channel> otherChannels;

    private static void close(java.nio.channels.Channel channel) throws IOException {
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
    }

    @BeforeEach
    void before() throws IOException {
        otherWorkers = new ArrayList<>();
        otherChannels = new ArrayList<>();
        peerListener = ServerSocketChannel.open();
        peerListener.bind(new InetSocketAddress("localhost", 0));
    }

    @AfterEach
    void after() throws IOException {
        if (worker != null && worker.isStarted()) {
            worker.stop(Deadline.immediate());
        }
        otherWorkers.forEach(otherWorker -> otherWorker.stop(Deadline.immediate()));
        for (Channel channel : otherChannels) {
            close(channel);
        }
        close(peer);
        close(registeredSocket);
        close(peerListener);
    }

    private IOWorkerImpl startWorker(String name) {
        worker = new IOWorkerImpl(name, IOWorkersGroupSettings.builder().id(name).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build());
        return worker.start();
    }

    /**
     * Opens a socket pair on the loopback and hands one end to the worker, keeping the other as {@link #peer} for the
     * test to write into. Writing there is what makes the worker's {@code onRead} fire.
     */
    private IOSession registerSession(IOEventsListener listener) throws IOException {
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();
        worker.register(true, registeredSocket, ClientBuilder.builder().id("io-worker-test").ioEventsListener(listener).build());
        await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == 1);
        return worker.getRegisteredSessions().get(0);
    }

    private void writeToPeer(String message) throws IOException {
        peer.write(ByteBuffer.wrap(message.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    @Test
    void startRunsTheIOThreadAndStopEndsIt() {
        startWorker("lifecycle-worker");

        assertThat(worker.isStarted()).isTrue();
        assertThat(worker.isThreadAlive()).isTrue();

        worker.stop(Deadline.immediate());

        assertThat(worker.isStarted()).isFalse();
        assertThat(worker.isThreadAlive()).as("the IO thread is dead by the time stop returns").isFalse();
    }

    @Test
    void stoppingTwiceIsANoOpTheSecondTime() {
        startWorker("double-stop-worker");

        worker.stop(Deadline.immediate());
        worker.stop(Deadline.immediate());

        assertThat(worker.isStarted()).isFalse();
        assertThat(worker.isThreadAlive()).isFalse();
    }

    @Test
    void aRegisteredSessionIsCountedUntilItStops() throws IOException {
        startWorker("registration-worker");

        IOSession session = registerSession(new CountingListener());
        assertThat(worker.getRegisteredSessions()).containsExactly(session);

        session.stop(Deadline.immediate());

        await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == 0);
    }

    @Test
    void aSessionIsConnectedUntilStopReturns() throws IOException {
        startWorker("connected-worker");

        IOSession session = registerSession(new CountingListener());
        assertThat(session.isConnected()).isTrue();

        session.stop(Deadline.immediate());

        assertThat(session.isConnected()).isFalse();
    }

    @Test
    void stoppingTheWorkerDisconnectsTheSessionsStillRegistered() throws IOException {
        startWorker("exit-worker");
        CountDownLatch disconnected = new CountDownLatch(1);
        registerSession(new CountingListener() {
            @Override
            public void onDisconnected(IOSession session) {
                disconnected.countDown();
            }
        });

        worker.stop(Deadline.immediate());

        assertThat(disconnected.getCount()).isZero();
        assertThat(peer.read(ByteBuffer.allocate(1))).as("the peer sees the socket closed").isEqualTo(-1);
    }

    /**
     * One command per cycle and a select that never times out: a registration left for a later cycle is only run if
     * the worker wakes itself for it.
     */
    @Test
    void registrationsLeftForALaterCycleAreStillRun() throws IOException {
        worker = new IOWorkerImpl("one-command-worker", IOWorkersGroupSettings.builder().id("one-command-worker").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().selectStrategy(new WakeupSelectStrategy(60_000)).build(), 1);
        worker.start();
        List<SocketChannel> sockets = new ArrayList<>();
        List<SocketChannel> peers = new ArrayList<>();
        try {
            for (int i = 0; i < 10; i++) {
                sockets.add(SocketChannel.open(peerListener.getLocalAddress()));
                peers.add(peerListener.accept());
            }
            for (SocketChannel socket : sockets) {
                worker.register(true, socket, clientBuilder(new CountingListener()));
            }

            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == sockets.size());
        } finally {
            worker.stop(Deadline.immediate());
            for (SocketChannel peer : peers) {
                close(peer);
            }
        }
    }

    @Test
    void aSocketConnectedByTheWorkerBecomesASession() throws IOException {
        startWorker("connect-worker");
        registeredSocket = SocketChannel.open();

        worker.connect(registeredSocket, (InetSocketAddress) peerListener.getLocalAddress(), clientBuilder(new CountingListener()));
        peer = peerListener.accept();

        await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == 1);
    }

    @Test
    void anAddressThatCannotBeResolvedClosesTheSocketAndReportsTheFailure() throws Exception {
        assertAFailedConnectionIsClosedAndReported(InetSocketAddress.createUnresolved("unresolved.invalid", 1));
    }

    @Test
    void aRefusedConnectionClosesTheSocketAndReportsTheFailure() throws Exception {
        InetSocketAddress closedPort = (InetSocketAddress) peerListener.getLocalAddress();
        peerListener.close();

        assertAFailedConnectionIsClosedAndReported(closedPort);
    }

    private void assertAFailedConnectionIsClosedAndReported(InetSocketAddress address) throws Exception {
        startWorker("failed-connect-worker");
        CompletableFuture<IOSession> failure = new CompletableFuture<>();
        registeredSocket = SocketChannel.open();

        worker.connect(registeredSocket, address, clientBuilder(new CountingListener() {
            @Override
            public void onDisconnected(IOSession session) {
                failure.complete(session);
            }
        }));

        assertThat(failure.get(10, TimeUnit.SECONDS)).as("no session was ever created").isNull();
        assertThat(registeredSocket.isOpen()).isFalse();
    }

    @Test
    void aConnectionStillPendingWhenTheWorkerStopsIsClosed() throws IOException {
        startWorker("pending-connect-worker");
        List<SocketChannel> backlogFillers = fillBacklog();
        try {
            registeredSocket = SocketChannel.open();
            worker.connect(registeredSocket, (InetSocketAddress) peerListener.getLocalAddress(), clientBuilder(new CountingListener()));
            await().atMost(Duration.ofSeconds(10)).until(registeredSocket::isConnectionPending);

            worker.stop(Deadline.immediate());

            assertThat(registeredSocket.isOpen()).isFalse();
        } finally {
            for (SocketChannel filler : backlogFillers) {
                close(filler);
            }
        }
    }

    @Test
    void aConnectionAfterTheWorkerStoppedIsRefused() throws IOException {
        startWorker("stopped-connect-worker").stop(Deadline.immediate());
        registeredSocket = SocketChannel.open();
        InetSocketAddress address = (InetSocketAddress) peerListener.getLocalAddress();

        assertThatThrownBy(() -> worker.connect(registeredSocket, address, clientBuilder(new CountingListener())))
                .isInstanceOf(IOException.class);
    }

    /**
     * Rebinds the listener with a backlog of one and never accepts: once its queue is full, the kernel drops further
     * connection requests, so a new connection stays pending.
     */
    private List<SocketChannel> fillBacklog() throws IOException {
        peerListener.close();
        peerListener = ServerSocketChannel.open();
        peerListener.bind(new InetSocketAddress("localhost", 0), 1);
        List<SocketChannel> fillers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            SocketChannel filler = SocketChannel.open();
            filler.configureBlocking(false);
            filler.connect(peerListener.getLocalAddress());
            fillers.add(filler);
        }
        return fillers;
    }

    private static ClientBuilder clientBuilder(IOEventsListener listener) {
        return ClientBuilder.builder().id("io-worker-test").ioEventsListener(listener).build();
    }

    @Test
    void aTaskProducerBlockedOnAFullQueueIsReleasedByTheDisconnection() throws Exception {
        AtomicInteger refused = new AtomicInteger();
        assertEveryProducedRequestIsAnsweredOnDisconnection((session, requests) -> {
            for (int i = 0; i < requests; i++) {
                session.processTask(() -> {
                }, (task, error) -> {
                    if (error != null) {
                        refused.incrementAndGet();
                    }
                });
            }
        }, refused);
    }

    @Test
    void aWriteProducerBlockedOnAFullQueueIsReleasedByTheDisconnection() throws Exception {
        AtomicInteger refused = new AtomicInteger();
        assertEveryProducedRequestIsAnsweredOnDisconnection((session, requests) -> {
            for (int i = 0; i < requests; i++) {
                session.send(ByteBuffer.allocate(8).putLong(i), null, (message, error, context) -> {
                    if (error != null) {
                        refused.incrementAndGet();
                    }
                }, false);
            }
        }, refused);
    }

    /**
     * Holds the IO thread in {@code onRead} so that a producer thread fills the session queue and blocks on it, then
     * stops the session from that IO thread: every request, queued or refused, must get its failure exactly once.
     */
    private void assertEveryProducedRequestIsAnsweredOnDisconnection(java.util.function.BiConsumer<IOSession, Integer> produce,
                                                                     AtomicInteger refused) throws Exception {
        int requests = 100_000;
        startWorker("full-queue-worker");
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        IOSession session = registerSession((ioSession, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            holding.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            ioSession.stop(Deadline.immediate());
        });
        writeToPeer("hold the IO thread");
        assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();

        Thread producer = new Thread(() -> produce.accept(session, requests), "full-queue-producer");
        producer.start();
        await().atMost(Duration.ofSeconds(10)).until(() -> producer.getState() == Thread.State.TIMED_WAITING);
        release.countDown();

        producer.join(10_000);
        assertThat(producer.isAlive()).as("the producer is released").isFalse();
        assertThat(refused).hasValue(requests);
    }

    /**
     * The socket full and writes queued behind it, the disconnection used to queue behind them too and wait for a
     * peer that never read: the stop then took 30 seconds and left the session open.
     */
    @Test
    void aStopClosesASessionWhosePeerStoppedReadingOnceItsDeadlinePassed() throws Exception {
        rebindWithoutReceiveBufferAutotuning();
        startWorker("unread-peer-worker");
        CountDownLatch disconnected = new CountDownLatch(1);
        IOSession session = registerSession(new IOEventsListener() {
            @Override
            public void onRead(IOSession ioSession, ByteBuffer message, long localReceiveTimeInNanos) {
                message.position(message.limit());
            }

            @Override
            public void onDisconnected(IOSession ioSession) {
                disconnected.countDown();
            }
        });
        registeredSocket.setOption(StandardSocketOptions.SO_SNDBUF, SMALL_SOCKET_BUFFER);
        AtomicInteger abandoned = new AtomicInteger();
        sendUntilThePeerStopsTakingWrites(session, abandoned);

        long start = System.nanoTime();
        session.stop(Deadline.of(Duration.ofMillis(200)));

        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(GENEROUS_DEADLINE);
        assertThat(disconnected.getCount()).as("disconnected when stop returns").isZero();
        assertThat(registeredSocket.isOpen()).isFalse();
        assertThat(abandoned).as("the writes left are reported failed").hasPositiveValue();
    }

    @Test
    void anImmediateStopStillSendsWhatWasQueuedToAPeerThatReads() throws Exception {
        startWorker("reading-peer-worker");
        IOSession session = registerSession(new CountingListener());
        for (int i = 0; i < 100; i++) {
            session.send(ByteBuffer.allocate(Long.BYTES).putLong(i), false);
        }

        session.stop(Deadline.immediate());

        assertThat(readUntilClosed(peer).get(10, TimeUnit.SECONDS)).isEqualTo(100 * Long.BYTES);
    }

    /**
     * The IO thread busy when the stop comes, its disconnection command runs before the socket reports writable: it
     * writes the queue itself, then disconnects, and the IO thread carries on.
     */
    @Test
    void aStopReachingABusyIOThreadSendsWhatPrecedesItAndLeavesTheThreadRunning() throws Exception {
        startWorker("busy-worker");
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        IOSession session = registerSession((ioSession, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            holding.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Thread stopping = new Thread(() -> session.stop(Deadline.immediate()), "stopping");
        try {
            writeToPeer("hold the IO thread");
            assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();
            // fewer than the write ring holds: nothing drains it while the IO thread is held
            for (int i = 0; i < 10; i++) {
                session.send(ByteBuffer.allocate(Long.BYTES).putLong(i), false);
            }
            stopping.start();
            stopping.join(GENEROUS_DEADLINE.toMillis());
            assertThat(stopping.isAlive()).as("the stop returned while the IO thread is held").isFalse();
        } finally {
            release.countDown();
        }

        assertThat(readUntilClosed(peer).get(10, TimeUnit.SECONDS)).isEqualTo(10 * Long.BYTES);
        close(peer);
        close(registeredSocket);
        CountDownLatch read = new CountDownLatch(1);
        registerSession((ioSession, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            read.countDown();
        });
        writeToPeer("still running");
        assertThat(read.await(10, TimeUnit.SECONDS)).as("the IO thread still reads").isTrue();
    }

    /**
     * The stop used to wait 30 seconds for an IO thread held in {@code onRead}, whatever its deadline.
     */
    @Test
    void aStopFromOutsideReturnsSoonAfterItsDeadlineWhileTheIOThreadIsHeld() throws Exception {
        startWorker("held-worker");
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch disconnected = new CountDownLatch(1);
        IOSession session = registerSession(new IOEventsListener() {
            @Override
            public void onRead(IOSession ioSession, ByteBuffer message, long localReceiveTimeInNanos) {
                message.position(message.limit());
                holding.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onDisconnected(IOSession ioSession) {
                disconnected.countDown();
            }
        });
        CompletableFuture<Void> disconnection;
        try {
            writeToPeer("hold the IO thread");
            assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();

            long start = System.nanoTime();
            disconnection = session.stop(Deadline.of(Duration.ofMillis(200))).toCompletableFuture();

            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(GENEROUS_DEADLINE);
            assertThat(disconnected.getCount()).as("still held").isOne();
            assertThat(disconnection).isNotDone();
        } finally {
            release.countDown();
        }
        assertThat(disconnection).succeedsWithin(Duration.ofSeconds(10));
        assertThat(disconnected.getCount()).isZero();
        assertThat(registeredSocket.isOpen()).isFalse();
    }

    @Test
    void whenDisconnectedCompletesOnceThePeerClosedTheConnectionWithoutAStop() throws Exception {
        startWorker("peer-close-worker");
        AtomicBoolean onDisconnectedReturned = new AtomicBoolean();
        IOSession session = registerSession(new CountingListener() {
            @Override
            public void onDisconnected(IOSession ioSession) {
                onDisconnectedReturned.set(true);
            }
        });
        AtomicBoolean afterOnDisconnected = new AtomicBoolean();
        CompletableFuture<Void> released = session.whenDisconnected()
                .thenRun(() -> afterOnDisconnected.set(onDisconnectedReturned.get())).toCompletableFuture();
        assertThat(released).isNotDone();

        close(peer);

        assertThat(released).succeedsWithin(Duration.ofSeconds(10));
        assertThat(afterOnDisconnected).isTrue();
        assertThat(session.stop(Deadline.immediate()).toCompletableFuture()).as("the same stage").isDone();
    }

    @Test
    void theStageAStopReturnsCompletesOnTheIOThreadOnceOnDisconnectedReturned() throws Exception {
        startWorker("disconnection-worker");
        AtomicReference<Thread> disconnectedOn = new AtomicReference<>();
        AtomicBoolean onDisconnectedReturned = new AtomicBoolean();
        CountDownLatch dependentAdded = new CountDownLatch(1);
        IOSession session = registerSession(new CountingListener() {
            @Override
            public void onDisconnected(IOSession ioSession) {
                disconnectedOn.set(Thread.currentThread());
                try {
                    dependentAdded.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                onDisconnectedReturned.set(true);
            }
        });
        AtomicReference<Thread> completedOn = new AtomicReference<>();
        AtomicBoolean afterOnDisconnected = new AtomicBoolean();
        CompletableFuture<Void> released;
        try {
            released = session.stop(Deadline.immediate()).thenRun(() -> {
                completedOn.set(Thread.currentThread());
                afterOnDisconnected.set(onDisconnectedReturned.get());
            }).toCompletableFuture();
            assertThat(released).as("onDisconnected still running").isNotDone();
        } finally {
            dependentAdded.countDown();
        }

        assertThat(released).succeedsWithin(Duration.ofSeconds(10));
        assertThat(afterOnDisconnected).isTrue();
        assertThat(completedOn.get()).as("the IO thread").isSameAs(disconnectedOn.get());
    }

    private static CompletableFuture<Integer> readUntilClosed(SocketChannel channel) {
        return CompletableFuture.supplyAsync(() -> {
            ByteBuffer in = ByteBuffer.allocate(4096);
            try {
                while (channel.read(in) >= 0) {
                    // until the session closes
                }
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            return in.position();
        });
    }

    /**
     * A buffer size set before the listener binds turns the kernel's autotuning off, which would otherwise grow the
     * buffers of a peer that does not read and take writes the test means to leave queued.
     */
    private void rebindWithoutReceiveBufferAutotuning() throws IOException {
        peerListener.close();
        peerListener = ServerSocketChannel.open();
        peerListener.setOption(StandardSocketOptions.SO_RCVBUF, SMALL_SOCKET_BUFFER);
        peerListener.bind(new InetSocketAddress("localhost", 0));
    }

    /**
     * Sends until a write stays queued, then a few more behind it.
     */
    private static void sendUntilThePeerStopsTakingWrites(IOSession session, AtomicInteger failed) {
        int chunkBytes = 64 * 1024;
        for (int chunk = 0; chunk < 1_000; chunk++) {
            session.send(ByteBuffer.allocate(chunkBytes).position(chunkBytes), null, (message, error, context) -> {
                if (error != null) {
                    failed.incrementAndGet();
                }
            }, false);
            if (chunk >= 3 && !session.waitForAllMessagesSent(Deadline.of(Duration.ofMillis(50)))) {
                return;
            }
        }
        fail("the peer took every write");
    }

    @Test
    void stopFromAnotherIOThreadDoesNotWaitForTheSessionIOThread() throws Exception {
        startWorker("held-worker");
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch heldDisconnected = new CountDownLatch(1);
        IOSession heldSession = registerSession(new IOEventsListener() {
            @Override
            public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
                message.position(message.limit());
                holding.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            @Override
            public void onDisconnected(IOSession session) {
                heldDisconnected.countDown();
            }
        });
        writeToPeer("hold the IO thread");
        assertThat(holding.await(10, TimeUnit.SECONDS)).as("the held worker is inside onRead").isTrue();

        IOWorkerImpl stoppingWorker = new IOWorkerImpl("stopping-worker", IOWorkersGroupSettings.builder().id("stopping-worker").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        CountDownLatch stopReturned = new CountDownLatch(1);
        try (SocketChannel stoppingSocket = SocketChannel.open(peerListener.getLocalAddress());
             SocketChannel stoppingPeer = peerListener.accept()) {
            stoppingWorker.register(true, stoppingSocket, ClientBuilder.builder().id("stopping-session").ioEventsListener((session, message, localReceiveTimeInNanos) -> {
                message.position(message.limit());
                heldSession.stop(Deadline.immediate());
                stopReturned.countDown();
            }).build());
            stoppingPeer.write(ByteBuffer.wrap(new byte[]{1}));

            assertThat(stopReturned.await(10, TimeUnit.SECONDS)).as("stop returned while the held IO thread is busy").isTrue();
            assertThat(heldDisconnected.getCount()).as("the disconnection waits for the held IO thread").isEqualTo(1);
            release.countDown();
            assertThat(heldDisconnected.await(10, TimeUnit.SECONDS)).as("the held IO thread ran the disconnection").isTrue();
        } finally {
            release.countDown();
            stoppingWorker.stop(Deadline.immediate());
        }
    }

    @Test
    void aSessionStoppedDuringAMigrationIsDisconnectedOnTheTargetWorker() throws Exception {
        startWorker("migration-source");
        AtomicReference<Thread> disconnectedOn = new AtomicReference<>();
        CountDownLatch disconnected = new CountDownLatch(1);
        IOSession migrating = registerSession(new CountingListener() {
            @Override
            public void onDisconnected(IOSession session) {
                disconnectedOn.set(Thread.currentThread());
                disconnected.countDown();
            }
        });

        IOWorkerImpl target = new IOWorkerImpl("migration-target", IOWorkersGroupSettings.builder().id("migration-target").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        AtomicReference<Thread> targetThread = new AtomicReference<>();
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (SocketChannel heldSocket = SocketChannel.open(peerListener.getLocalAddress());
             SocketChannel heldPeer = peerListener.accept()) {
            target.register(true, heldSocket, ClientBuilder.builder().id("held-session").ioEventsListener((session, message, localReceiveTimeInNanos) -> {
                message.position(message.limit());
                targetThread.set(Thread.currentThread());
                holding.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).build());
            heldPeer.write(ByteBuffer.wrap(new byte[]{1}));
            assertThat(holding.await(10, TimeUnit.SECONDS)).as("the target worker is inside onRead").isTrue();

            CompletableFuture<Void> migration = worker.migrateIOSession(migrating, target);
            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == 0);
            Thread stopper = new Thread(() -> migrating.stop(Deadline.immediate()), "migrating-session-stopper");
            stopper.start();
            stopper.join(10_000);
            assertThat(stopper.isAlive()).as("stop returned").isFalse();
            assertThat(disconnected.getCount()).as("the detached session waits for its target worker").isEqualTo(1);

            release.countDown();

            assertThat(disconnected.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(disconnectedOn.get()).as("disconnected on the target IO thread").isSameAs(targetThread.get());
            assertThat(migration).isCompleted();
            assertThat(target.getRegisteredSessions()).as("the target worker let the session go").doesNotContain(migrating);
            assertThat(peer.read(ByteBuffer.allocate(1))).as("the peer sees the socket closed").isEqualTo(-1);
        } finally {
            release.countDown();
            target.stop(Deadline.immediate());
        }
    }

    @Test
    void aTLSSessionFailingItsHandshakeOnStartIsReportedOnceAndNotLeftRegistered() throws Exception {
        startWorker("tls-failing-worker");
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();
        peer.setOption(StandardSocketOptions.SO_LINGER, 0);
        peer.close();
        assertThatThrownBy(() -> registeredSocket.read(ByteBuffer.allocate(1))).as("the reset reached the socket").isInstanceOf(IOException.class);
        AtomicInteger errors = new AtomicInteger();
        CountDownLatch disconnected = new CountDownLatch(1);

        worker.register(true, registeredSocket, ClientBuilder.builder().id("tls-failing-session")
                .SSLSettings(SSLSettings.builder().sslContext(AbstractTest.getClientSSLContext()).build())
                .ioEventsListener(new CountingListener() {
                    @Override
                    public void onError(IOSession session, Exception error) {
                        errors.incrementAndGet();
                    }

                    @Override
                    public void onDisconnected(IOSession session) {
                        disconnected.countDown();
                    }
                }).build());

        assertThat(disconnected.await(10, TimeUnit.SECONDS)).isTrue();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(worker.getRegisteredSessions()).isEmpty());
        assertThat(errors).hasValue(1);
    }

    @Test
    void aTLSSessionWhoseHandshakeCannotBeginIsReportedAndNotLeftRegistered() throws Exception {
        startWorker("tls-begin-failing-worker");
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();
        AtomicInteger failedHandshakes = new AtomicInteger();
        CountDownLatch disconnected = new CountDownLatch(1);

        worker.register(true, registeredSocket, ClientBuilder.builder().id("tls-begin-failing-session")
                .SSLSettings(SSLSettings.builder().sslContext(AbstractTest.getClientSSLContext())
                        .engineSetupForSecureSession(engine -> engine.setEnabledProtocols(new String[0])).build())
                .ioEventsListener(new CountingListener() {
                    @Override
                    public void onFailedSSLHandshake(IOSession session, SSLHandshakeException e) {
                        failedHandshakes.incrementAndGet();
                    }

                    @Override
                    public void onDisconnected(IOSession session) {
                        disconnected.countDown();
                    }
                }).build());

        assertThat(disconnected.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(failedHandshakes).hasValue(1);
        assertThat(worker.getRegisteredSessions()).isEmpty();
    }

    @Test
    void handshakesStartedWhenOthersTimeOutTimeOutToo() throws Exception {
        startWorker("tls-reconnecting-worker");
        int reconnections = 3;
        AtomicInteger attempts = new AtomicInteger();
        List<IOSession> timedOut = new CopyOnWriteArrayList<>();
        IOEventsListener listener = new CountingListener() {
            @Override
            public void onFailedSSLHandshake(IOSession session, SSLHandshakeException e) {
                timedOut.add(session);
                if (attempts.getAndIncrement() < reconnections) {
                    registerWithASilentPeer(this, Duration.ofMillis(100));
                }
            }
        };

        registerWithASilentPeer(listener, Duration.ofMillis(100));
        registerWithASilentPeer(listener, Duration.ofMillis(100));

        await().until(() -> timedOut.size() == 2 + reconnections && worker.getRegisteredSessionsCount() == 0);
        assertThat(timedOut).as("each is reported once").doesNotHaveDuplicates();
    }

    @Test
    void aHandshakeStoppedBeforeItsDeadlineIsNotReportedAsTimedOut() throws Exception {
        startWorker("tls-stopped-worker");
        List<IOSession> timedOut = new CopyOnWriteArrayList<>();
        IOEventsListener listener = new CountingListener() {
            @Override
            public void onFailedSSLHandshake(IOSession session, SSLHandshakeException e) {
                timedOut.add(session);
            }
        };
        registerWithASilentPeer(listener, Duration.ofMillis(500));
        await().until(() -> worker.getRegisteredSessionsCount() == 1);
        IOSession stopped = worker.getRegisteredSessions().get(0);
        registerWithASilentPeer(listener, Duration.ofMillis(800));

        stopped.stop(Deadline.immediate());

        await().until(() -> !timedOut.isEmpty());
        assertThat(timedOut).doesNotContain(stopped);
    }

    private void registerWithASilentPeer(IOEventsListener listener, Duration handshakeTimeout) {
        try {
            SocketChannel socket = SocketChannel.open(peerListener.getLocalAddress());
            otherChannels.add(socket);
            worker.register(true, socket, clientBuilder(listener).toBuilder()
                    .SSLSettings(SSLSettings.builder().sslContext(AbstractTest.getClientSSLContext()).handshakeTimeout(handshakeTimeout).build())
                    .build());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void aSessionStoppedInOnConnectedIsNotLeftRegistered() throws Exception {
        startWorker("stopped-on-connect-worker");
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();
        CountDownLatch disconnected = new CountDownLatch(1);

        worker.register(true, registeredSocket, ClientBuilder.builder().id("stopped-on-connect-session")
                .ioEventsListener(new CountingListener() {
                    @Override
                    public void onConnected(IOSession session) {
                        session.stop(Deadline.immediate());
                    }

                    @Override
                    public void onDisconnected(IOSession session) {
                        disconnected.countDown();
                    }
                }).build());

        assertThat(disconnected.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(worker.getRegisteredSessions()).isEmpty();
        assertThat(peer.read(ByteBuffer.allocate(1))).as("the peer sees the socket closed").isEqualTo(-1);
    }

    @Test
    void registeringOnAStoppedWorkerIsRefused() throws IOException {
        startWorker("stopped-worker").stop(Deadline.immediate());
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();

        assertThatThrownBy(() -> worker.register(true, registeredSocket,
                ClientBuilder.builder().id("late-session").ioEventsListener(new CountingListener()).build()))
                .isInstanceOf(IOException.class);
    }

    @Test
    void aMigrationToAStoppedWorkerFailsAndLeavesTheSessionWhereItWas() throws Exception {
        startWorker("migration-origin");
        CountingListener listener = new CountingListener();
        IOSession session = registerSession(listener);
        IOWorkerImpl stoppedTarget = new IOWorkerImpl("stopped-target", IOWorkersGroupSettings.builder().id("stopped-target").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start().stop(Deadline.immediate());

        CompletableFuture<Void> migration = worker.migrateIOSession(session, stoppedTarget);

        await().atMost(Duration.ofSeconds(10)).until(migration::isDone);
        assertThat(migration).isCompletedExceptionally();
        assertThat(worker.getRegisteredSessions()).containsExactly(session);
        writeToPeer("still served");
        await().atMost(Duration.ofSeconds(10)).until(() -> listener.bytesRead.get() == "still served".length());
    }

    @Test
    void manySessionsCanBeMigratedAtOnceFromTheirOwnIOThread() throws Exception {
        int migrations = 50;
        startWorker("crowded-worker");
        IOWorkerImpl target = new IOWorkerImpl("crowded-target", IOWorkersGroupSettings.builder().id("crowded-target").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        List<SocketChannel> sockets = new ArrayList<>();
        try {
            for (int i = 0; i < migrations; i++) {
                sockets.add(SocketChannel.open(peerListener.getLocalAddress()));
                sockets.add(peerListener.accept());
                worker.register(true, sockets.get(sockets.size() - 2), ClientBuilder.builder().id("crowded-" + i).ioEventsListener(new CountingListener()).build());
            }
            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == migrations);
            List<IOSession> toMigrate = worker.getRegisteredSessions();
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            CountDownLatch submitted = new CountDownLatch(1);
            registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
            peer = peerListener.accept();
            worker.register(true, registeredSocket, ClientBuilder.builder().id("migrating-trigger").ioEventsListener(new CountingListener() {
                @Override
                public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
                    super.onRead(session, message, localReceiveTimeInNanos);
                    toMigrate.forEach(migrating -> futures.add(worker.migrateIOSession(migrating, target)));
                    submitted.countDown();
                }
            }).build());
            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == migrations + 1);

            writeToPeer("migrate them all");

            assertThat(submitted.await(10, TimeUnit.SECONDS)).as("the IO thread did not wait for itself").isTrue();
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
            assertThat(target.getRegisteredSessionsCount()).isEqualTo(migrations);
        } finally {
            target.stop(Deadline.immediate());
            for (SocketChannel socket : sockets) {
                close(socket);
            }
        }
    }

    /**
     * What a proxy does when many of its connections drop at once.
     */
    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void twoIOThreadsStoppingManySessionsOfEachOtherDoNotWaitForEachOther() throws Exception {
        int sessionsPerWorker = 50;
        startWorker("stopping-each-other");
        IOWorkerImpl otherWorker = new IOWorkerImpl("stopping-each-other-too", IOWorkersGroupSettings.builder().id("stopping-each-other-too").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        List<SocketChannel> sockets = new ArrayList<>();
        try {
            for (IOWorkerImpl ioWorker : List.of(worker, otherWorker)) {
                for (int i = 0; i < sessionsPerWorker; i++) {
                    SocketChannel socket = SocketChannel.open(peerListener.getLocalAddress());
                    sockets.add(socket);
                    sockets.add(peerListener.accept());
                    ioWorker.register(true, socket, clientBuilder(new CountingListener()));
                }
                await().atMost(Duration.ofSeconds(10)).until(() -> ioWorker.getRegisteredSessionsCount() == sessionsPerWorker);
            }
            List<IOSession> sessions = worker.getRegisteredSessions();
            List<IOSession> otherSessions = otherWorker.getRegisteredSessions();
            CyclicBarrier bothInACallback = new CyclicBarrier(2);

            sessions.get(0).processTask(() -> stopAll(otherSessions, bothInACallback));
            otherSessions.get(0).processTask(() -> stopAll(sessions, bothInACallback));

            for (IOSession session : sessions) {
                assertThat(session.whenDisconnected().toCompletableFuture()).succeedsWithin(Duration.ofSeconds(10));
            }
            for (IOSession session : otherSessions) {
                assertThat(session.whenDisconnected().toCompletableFuture()).succeedsWithin(Duration.ofSeconds(10));
            }
        } finally {
            worker.stop(Deadline.immediate());
            otherWorker.stop(Deadline.immediate());
            for (SocketChannel socket : sockets) {
                close(socket);
            }
        }
    }

    private static void stopAll(List<IOSession> sessions, CyclicBarrier bothInACallback) {
        try {
            bothInACallback.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        sessions.forEach(session -> session.stop(Deadline.immediate()));
    }

    @Test
    void sessionsWithDataToReadMoveInTheSameCycle() throws Exception {
        int migrations = 8;
        startWorker("moving-together");
        IOWorkerImpl target = new IOWorkerImpl("moving-together-target", IOWorkersGroupSettings.builder().id("moving-together-target").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        List<SocketChannel> sockets = new ArrayList<>();
        List<SocketChannel> peers = new ArrayList<>();
        CountingListener moved = new CountingListener();
        try {
            for (int i = 0; i < migrations; i++) {
                sockets.add(SocketChannel.open(peerListener.getLocalAddress()));
                peers.add(peerListener.accept());
                worker.register(true, sockets.get(i), ClientBuilder.builder().id("moving-" + i).ioEventsListener(moved).build());
            }
            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == migrations);
            List<IOSession> toMigrate = worker.getRegisteredSessions();
            CompletableFuture<List<CompletableFuture<Void>>> submitted = new CompletableFuture<>();
            registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
            peer = peerListener.accept();
            worker.register(true, registeredSocket, ClientBuilder.builder().id("moving-trigger").ioEventsListener((session, message, localReceiveTimeInNanos) -> {
                message.position(message.limit());
                try {
                    for (SocketChannel movingPeer : peers) {
                        movingPeer.write(ByteBuffer.wrap(new byte[]{1}));
                    }
                } catch (IOException e) {
                    submitted.completeExceptionally(e);
                }
                submitted.complete(toMigrate.stream().map(moving -> worker.migrateIOSession(moving, target)).collect(Collectors.toList()));
            }).build());
            await().atMost(Duration.ofSeconds(10)).until(() -> worker.getRegisteredSessionsCount() == migrations + 1);

            writeToPeer("move them all");

            for (CompletableFuture<Void> migration : submitted.get(10, TimeUnit.SECONDS)) {
                assertThat(migration).succeedsWithin(Duration.ofSeconds(10));
            }
            await().atMost(Duration.ofSeconds(10)).until(() -> moved.bytesRead.get() == migrations);
        } finally {
            target.stop(Deadline.immediate());
            for (SocketChannel socket : sockets) {
                close(socket);
            }
            for (SocketChannel movingPeer : peers) {
                close(movingPeer);
            }
        }
    }

    @Test
    void aSessionRegisteredFromAnotherThreadIsConnectedOnItsIOThread() throws Exception {
        startWorker("registering-worker");
        AtomicReference<Thread> connectedOn = new AtomicReference<>();
        AtomicReference<Thread> readOn = new AtomicReference<>();
        registerSession(new CountingListener() {
            @Override
            public void onConnected(IOSession session) {
                connectedOn.set(Thread.currentThread());
            }

            @Override
            public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
                super.onRead(session, message, localReceiveTimeInNanos);
                readOn.set(Thread.currentThread());
            }
        });
        writeToPeer("find the IO thread");
        await().atMost(Duration.ofSeconds(10)).until(() -> readOn.get() != null);

        assertThat(connectedOn.get()).isSameAs(readOn.get());
    }

    private IOWorkerImpl startOtherWorker(String name) {
        IOWorkerImpl otherWorker = new IOWorkerImpl(name, IOWorkersGroupSettings.builder().id(name).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        otherWorkers.add(otherWorker);
        return otherWorker;
    }

    /**
     * A session beside the one of {@link #registerSession}, its two sockets closed after the test.
     */
    private IOSession registerOtherSession(IOWorkerImpl target, IOEventsListener listener) throws IOException {
        Set<IOSession> before = new HashSet<>(target.getRegisteredSessions());
        SocketChannel socket = SocketChannel.open(peerListener.getLocalAddress());
        otherChannels.add(socket);
        otherChannels.add(peerListener.accept());
        target.register(true, socket, clientBuilder(listener));
        await().until(() -> target.getRegisteredSessionsCount() == before.size() + 1);
        return target.getRegisteredSessions().stream().filter(session -> !before.contains(session)).findFirst().orElseThrow();
    }

    /**
     * Keeps the session's IO thread inside a task until the latch is released or the thread interrupted.
     */
    private static void holdIOThread(IOSession session, CountDownLatch release) throws InterruptedException {
        CountDownLatch holding = new CountDownLatch(1);
        session.processTask(() -> {
            holding.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void sessionsWhoseStopIsStillQueuedWhenTheWorkerStopsAreDisconnected() throws Exception {
        worker = new IOWorkerImpl("queued-stops", IOWorkersGroupSettings.builder().id("queued-stops").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build(), 1).start();
        IOSession holder = registerOtherSession(worker, new CountingListener());
        List<IOSession> sessions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            sessions.add(registerOtherSession(worker, new CountingListener()));
        }
        holdIOThread(holder, new CountDownLatch(1));
        for (IOSession session : sessions) {
            session.stop(Deadline.immediate());
        }

        worker.stop(Deadline.immediate());

        assertThat(sessions).allSatisfy(session -> assertThat(session.whenDisconnected().toCompletableFuture()).isCompleted());
    }

    @Test
    void socketsStillQueuedWhenTheWorkerStopsAreClosed() throws Exception {
        worker = startWorkerRunningOneCommandPerCycle("queued-sockets");
        SocketChannel toRegister = SocketChannel.open(peerListener.getLocalAddress());
        SocketChannel toConnect = SocketChannel.open();
        otherChannels.addAll(List.of(toRegister, toConnect));
        holdIOThreadWithACommandQueued(worker);
        worker.register(true, toRegister, clientBuilder(new CountingListener()));
        worker.connect(toConnect, (InetSocketAddress) peerListener.getLocalAddress(), clientBuilder(new CountingListener()));

        worker.stop(Deadline.immediate());

        assertThat(toRegister.isOpen()).isFalse();
        assertThat(toConnect.isOpen()).isFalse();
    }

    @Test
    void aMigrationStillQueuedWhenTheWorkerStopsFailsAndItsSessionIsDisconnected() throws Exception {
        worker = startWorkerRunningOneCommandPerCycle("queued-migration");
        IOWorkerImpl target = startOtherWorker("queued-migration-target");
        IOSession session = registerOtherSession(worker, new CountingListener());
        holdIOThreadWithACommandQueued(worker);
        CompletableFuture<Void> migration = worker.migrateIOSession(session, target);

        worker.stop(Deadline.immediate());

        assertThat(migration).isCompletedExceptionally();
        assertThat(session.whenDisconnected().toCompletableFuture()).isCompleted();
        assertThat(target.getRegisteredSessionsCount()).isZero();
    }

    @Test
    void aSessionWhoseTargetStopsBeforeTakingItGoesBackToItsWorker() throws Exception {
        startWorker("return-source");
        IOSession session = registerSession(new CountingListener());
        IOWorkerImpl target = startWorkerRunningOneCommandPerCycle("return-target");
        otherWorkers.add(target);
        holdIOThreadWithACommandQueued(target);
        CompletableFuture<Void> migration = worker.migrateIOSession(session, target);
        await().until(() -> worker.getRegisteredSessionsCount() == 0);

        target.stop(Deadline.immediate());

        assertThat(migration).isCompletedExceptionally();
        await().until(() -> worker.getRegisteredSessions().contains(session));
        session.send(new byte[3]);
        assertThat(peer.read(ByteBuffer.allocate(3))).isEqualTo(3);
    }

    @Test
    void aSessionThatLosesBothItsWorkersDuringAMoveIsClosed() throws Exception {
        startWorker("lost-source");
        IOSession session = registerSession(new CountingListener());
        IOWorkerImpl target = startWorkerRunningOneCommandPerCycle("lost-target");
        otherWorkers.add(target);
        holdIOThreadWithACommandQueued(target);
        CompletableFuture<Void> migration = worker.migrateIOSession(session, target);
        await().until(() -> worker.getRegisteredSessionsCount() == 0);
        worker.stop(Deadline.immediate());

        target.stop(Deadline.immediate());

        assertThat(migration).isCompletedExceptionally();
        assertThat(session.whenDisconnected().toCompletableFuture()).isCompleted();
        assertThat(registeredSocket.isOpen()).isFalse();
    }

    @Test
    void aPauseStillQueuedWhenTheWorkerStopsReturns() throws Exception {
        worker = startWorkerRunningOneCommandPerCycle("queued-pause");
        IOSession session = registerOtherSession(worker, new CountingListener());
        holdIOThreadWithACommandQueued(worker);
        Thread pauser = startDaemon(() -> session.pause(Deadline.immediate()));
        await().until(() -> pauser.getState() == Thread.State.WAITING);

        worker.stop(Deadline.immediate());

        pauser.join(10_000);
        assertThat(pauser.isAlive()).isFalse();
    }

    private static IOWorkerImpl startWorkerRunningOneCommandPerCycle(String name) {
        return new IOWorkerImpl(name, IOWorkersGroupSettings.builder().id(name).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build(), 1).start();
    }

    /**
     * The queued command is the only one the worker still runs if it is stopped while held: those queued next are drained.
     */
    private void holdIOThreadWithACommandQueued(IOWorkerImpl held) throws Exception {
        IOSessionImpl holder = (IOSessionImpl) registerOtherSession(held, new CountingListener());
        holdIOThread(holder, new CountDownLatch(1));
        held.submitPauseRequest(holder, new CountDownLatch(1));
    }

    @Test
    void aSessionStillFlushingItsStopWhenTheWorkerStopsIsDisconnected() throws Exception {
        rebindWithoutReceiveBufferAutotuning();
        startWorker("flushing-stop");
        AtomicInteger failed = new AtomicInteger();
        IOSession session = registerSession(new CountingListener());
        sendUntilThePeerStopsTakingWrites(session, failed);
        Thread stopper = new Thread(() -> session.stop(Deadline.of(Duration.ofSeconds(60))), "flushing-stopper");
        stopper.start();
        await().until(() -> !session.isStarted() && stopper.getState() == Thread.State.TIMED_WAITING);

        worker.stop(Deadline.immediate());

        assertThat(session.whenDisconnected().toCompletableFuture()).isCompleted();
        assertThat(registeredSocket.isOpen()).isFalse();
        stopper.join(10_000);
        assertThat(stopper.isAlive()).as("the stop returns without waiting out its deadline").isFalse();
    }

    @Test
    @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void pausingOrResumingADisconnectedSessionReturns() throws Exception {
        startWorker("pause-disconnected");
        IOSession session = registerSession(new CountingListener());
        session.stop(Deadline.immediate());
        await().until(() -> session.whenDisconnected().toCompletableFuture().isDone());

        session.pause(Deadline.immediate());
        session.resume();
    }

    @Test
    void aPausedSessionStaysPausedOnceMovedToAnotherWorker() throws Exception {
        startWorker("paused-source");
        IOWorkerImpl target = startOtherWorker("paused-target");
        CountingListener listener = new CountingListener();
        IOSession session = registerSession(listener);
        session.pause(Deadline.immediate());
        session.send(new byte[3]);
        writeToPeer("hello");

        worker.migrateIOSession(session, target).get(10, TimeUnit.SECONDS);

        peer.configureBlocking(false);
        await().pollDelay(Duration.ofMillis(300)).untilAsserted(() -> assertThat(listener.bytesRead).hasValue(0));
        assertThat(peer.read(ByteBuffer.allocate(3))).as("nothing is written either").isZero();

        session.resume();

        await().untilAsserted(() -> assertThat(listener.bytesRead).hasValue(5));
        await().untilAsserted(() -> assertThat(peer.read(ByteBuffer.allocate(3))).isEqualTo(3));
    }

    @Test
    void aPausedSessionCanBeResumedWhileItMoves() throws Exception {
        CountingListener listener = new CountingListener();
        CountDownLatch release = new CountDownLatch(1);
        IOSession session = pausedSessionMovingToABusyWorker(listener, release);
        writeToPeer("hello");

        Thread resumer = startDaemon(session::resume);
        resumer.join(10_000);
        assertThat(resumer.isAlive()).as("resume does not wait for the move").isFalse();
        release.countDown();

        await().untilAsserted(() -> assertThat(listener.bytesRead).hasValue(5));
    }

    @Test
    void aTaskGivenToAPausedSessionWhileItMovesIsRun() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        IOSession session = pausedSessionMovingToABusyWorker(new CountingListener(), release);
        CountDownLatch ran = new CountDownLatch(1);

        session.processTask(ran::countDown);
        release.countDown();

        assertThat(ran.await(10, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void aStopWhileASessionWithAFullQueueMovesDoesNotHoldTheWorkerItLeaves() throws Exception {
        startWorker("full-move-source");
        IOWorkerImpl target = startOtherWorker("full-move-target");
        IOSession session = registerSession(new CountingListener());
        IOSession staying = registerOtherSession(worker, new CountingListener());
        CountDownLatch release = new CountDownLatch(1);
        holdIOThread(registerOtherSession(target, new CountingListener()), release);
        worker.migrateIOSession(session, target);
        await().until(() -> !worker.getRegisteredSessions().contains(session));
        for (int i = 0; i < IOSettings.builder().build().getTasksRingBufferSize(); i++) {
            session.send(new byte[3]);
        }
        startDaemon(() -> session.stop(Deadline.immediate()));
        await().pollDelay(Duration.ofMillis(300)).until(() -> !session.isStarted());

        CountDownLatch ran = new CountDownLatch(1);
        boolean servedWhileMoving;
        try {
            staying.processTask(ran::countDown);
            servedWhileMoving = ran.await(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
        }

        assertThat(servedWhileMoving).as("the worker the session leaves still serves its other sessions").isTrue();
        await().until(() -> session.whenDisconnected().toCompletableFuture().isDone());
    }

    @Test
    void theWorkerASessionLeavesNoLongerWritesToIt() throws Exception {
        startWorker("send-after-detach-source");
        IOWorkerImpl target = startOtherWorker("send-after-detach-target");
        IOSession session = registerSession(new CountingListener());
        IOSession staying = registerOtherSession(worker, new CountingListener());
        CountDownLatch release = new CountDownLatch(1);
        holdIOThread(registerOtherSession(target, new CountingListener()), release);
        worker.migrateIOSession(session, target);
        await().until(() -> !worker.getRegisteredSessions().contains(session));
        peer.configureBlocking(false);
        ByteBuffer received = ByteBuffer.allocate(2);

        try {
            CountDownLatch sent = new CountDownLatch(1);
            staying.processTask(() -> {
                session.send(new byte[]{1});
                sent.countDown();
            });
            assertThat(sent.await(10, TimeUnit.SECONDS)).isTrue();
            await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(1)).until(() -> {
                peer.read(received);
                return received.position() == 0;
            });
        } finally {
            release.countDown();
        }

        await().untilAsserted(() -> {
            peer.read(received);
            assertThat(received.position()).as("written by the worker taking the session").isEqualTo(1);
        });
    }

    @Test
    void theWorkerTakingASessionCanSendToItBeforeAttachingIt() throws Exception {
        rebindWithoutReceiveBufferAutotuning();
        startWorker("send-before-attach-source");
        IOWorkerImpl target = startOtherWorker("send-before-attach-target");
        IOSession session = registerSession(new CountingListener());
        IOSession holder = registerOtherSession(target, new CountingListener());
        ByteBuffer chunk = ByteBuffer.allocate(1024 * 1024).position(1024 * 1024);
        AtomicInteger refused = new AtomicInteger();
        AtomicReference<RuntimeException> thrown = new AtomicReference<>();
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        holder.processTask(() -> {
            holding.countDown();
            await().until(() -> !worker.getRegisteredSessions().contains(session));
            try {
                for (int i = 0; i < 2 * IOSettings.DEFAULT_TASKS_RING_BUFFER_SIZE; i++) {
                    session.send(chunk.duplicate(), null, (message, error, context) -> {
                        if (error != null) {
                            refused.incrementAndGet();
                        }
                    }, false);
                }
            } catch (RuntimeException e) {
                thrown.set(e);
            }
            done.countDown();
        });
        assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();

        worker.migrateIOSession(session, target);

        assertThat(done.await(5, TimeUnit.SECONDS)).as("its sends do not wait for itself").isTrue();
        assertThat(thrown).hasNullValue();
        assertThat(refused).as("refused once its queue is full, like on any IO thread").hasPositiveValue();
    }

    private IOSession pausedSessionMovingToABusyWorker(IOEventsListener listener, CountDownLatch release) throws Exception {
        startWorker("paused-move-source");
        IOWorkerImpl target = startOtherWorker("paused-move-target");
        IOSession session = registerSession(listener);
        session.pause(Deadline.immediate());
        holdIOThread(registerOtherSession(target, new CountingListener()), release);
        worker.migrateIOSession(session, target);
        await().until(() -> worker.getRegisteredSessionsCount() == 0);
        return session;
    }

    private static Thread startDaemon(Runnable action) {
        Thread thread = new Thread(action, "io-worker-test-caller");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    @Test
    void aPausedSessionWhoseQueueFilledUpCanBeResumed() throws Exception {
        startWorker("full-paused");
        IOSession session = registerSession(new CountingListener());
        int messages = 10 * IOSettings.DEFAULT_TASKS_RING_BUFFER_SIZE;
        session.pause(Deadline.immediate());
        Thread producer = startDaemon(() -> {
            for (int i = 0; i < messages; i++) {
                session.send(new byte[1]);
            }
        });
        await().until(() -> producer.getState() == Thread.State.TIMED_WAITING);

        Thread resumer = startDaemon(session::resume);

        resumer.join(10_000);
        assertThat(resumer.isAlive()).as("resume returned").isFalse();
        peer.configureBlocking(false);
        ByteBuffer received = ByteBuffer.allocate(messages + 1);
        await().untilAsserted(() -> {
            peer.read(received);
            assertThat(received.position()).isEqualTo(messages);
        });
    }

    @Test
    void aSessionWhosePeerStoppedReadingCanBePausedAndResumed() throws Exception {
        rebindWithoutReceiveBufferAutotuning();
        startWorker("pause-blocked-writes");
        IOSession session = registerSession(new CountingListener());
        sendUntilThePeerStopsTakingWrites(session, new AtomicInteger());

        Thread pauser = startDaemon(() -> {
            session.pause(Deadline.immediate());
            session.resume();
        });
        pauser.join(10_000);
        assertThat(pauser.isAlive()).as("pause and resume returned").isFalse();

        ByteBuffer drained = ByteBuffer.allocate(64 * 1024);
        peer.configureBlocking(false);
        await().until(() -> {
            while (peer.read(drained.clear()) > 0) {
                // until the socket is empty
            }
            return session.waitForAllMessagesSent(Deadline.immediate());
        });
    }

    @Test
    void aTaskQueuedJustBeforeAPauseIsRun() throws Exception {
        startWorker("task-before-pause");
        IOSession session = registerSession(new CountingListener());

        for (int i = 0; i < 1_000; i++) {
            CountDownLatch ran = new CountDownLatch(1);
            session.processTask(ran::countDown);
            session.pause(Deadline.immediate());
            assertThat(ran.await(10, TimeUnit.SECONDS)).as("task %s", i).isTrue();
            session.resume();
        }
    }

    @Test
    void twoIOThreadsCanResumeSessionsOfEachOtherAtOnce() throws Exception {
        startWorker("mutual-resume-1");
        IOWorkerImpl other = startOtherWorker("mutual-resume-2");
        IOSession first = registerSession(new CountingListener());
        IOSession second = registerOtherSession(other, new CountingListener());
        CyclicBarrier bothInATask = new CyclicBarrier(2);
        CountDownLatch done = new CountDownLatch(2);

        first.processTask(() -> resumeFromATask(second, bothInATask, done));
        second.processTask(() -> resumeFromATask(first, bothInATask, done));

        assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
    }

    private static void resumeFromATask(IOSession session, CyclicBarrier bothInATask, CountDownLatch done) {
        try {
            bothInATask.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        session.resume();
        done.countDown();
    }

    @Test
    void aMessageSentWhileItsSessionWaitsForABusyWorkerIsDelivered() throws Exception {
        startWorker("slow-move-source");
        IOWorkerImpl target = startOtherWorker("slow-move-target");
        IOSession session = registerSession(new CountingListener());
        CountDownLatch release = new CountDownLatch(1);
        holdIOThread(registerOtherSession(target, new CountingListener()), release);
        worker.migrateIOSession(session, target);
        await().until(() -> worker.getRegisteredSessionsCount() == 0);

        session.send(new byte[3]);
        release.countDown();

        peer.configureBlocking(false);
        await().untilAsserted(() -> assertThat(peer.read(ByteBuffer.allocate(3))).isEqualTo(3));
    }

    @Test
    void anIOThreadCanSendToASessionThatIsMovingToIt() throws Exception {
        startWorker("send-to-moving-source");
        IOWorkerImpl target = startOtherWorker("send-to-moving-target");
        IOSession moving = registerSession(new CountingListener());
        IOSession sender = registerOtherSession(target, new CountingListener());
        CountDownLatch sent = new CountDownLatch(1);
        sender.processTask(() -> {
            worker.migrateIOSession(moving, target);
            await().until(() -> worker.getRegisteredSessionsCount() == 0);
            moving.send(new byte[3]);
            sent.countDown();
        });

        assertThat(sent.await(10, TimeUnit.SECONDS)).as("the IO thread is not blocked by its own send").isTrue();
        peer.configureBlocking(false);
        await().untilAsserted(() -> assertThat(peer.read(ByteBuffer.allocate(3))).isEqualTo(3));
    }

    @Test
    void buildersRefusedByAFullQueueDoNotHoldTheLowWatermarkBack() throws Exception {
        startWorker("refused-builders");
        List<Boolean> watermarks = new CopyOnWriteArrayList<>();
        registeredSocket = SocketChannel.open(peerListener.getLocalAddress());
        peer = peerListener.accept();
        worker.register(true, registeredSocket, clientBuilder(new CountingListener() {
            @Override
            public void onWatermarkEvent(IOSession session, boolean highWatermarkReached, long inFlightBytes) {
                watermarks.add(highWatermarkReached);
            }
        }).toBuilder().ioSettings(IOSettings.builder().orderedWrites(true).tasksRingBufferSize(4)
                .writeHighWatermark(100).writeLowWatermark(10).build()).build());
        await().until(() -> worker.getRegisteredSessionsCount() == 1);
        IOSession session = worker.getRegisteredSessions().get(0);
        AtomicInteger sent = new AtomicInteger();
        AtomicInteger refused = new AtomicInteger();

        session.processTask(() -> {
            for (int i = 0; i < 20; i++) {
                session.send(new FiftyBytesBuilder(), null,
                        (message, error, context) -> (error == null ? sent : refused).incrementAndGet());
            }
        });

        await().until(() -> sent.get() + refused.get() == 20);
        assertThat(refused).hasPositiveValue();
        await().untilAsserted(() -> assertThat(watermarks).containsExactly(true, false));
    }

    @Test
    void theBytesSentToAStoppedSessionAreReportedWhole() throws Exception {
        startWorker("send-after-stop");
        AtomicReference<String> failed = new AtomicReference<>();
        IOSession session = registerSession(new CountingListener() {
            @Override
            public void onWriteFailure(IOSession ioSession, ByteBuffer message) {
                failed.set(java.nio.charset.StandardCharsets.UTF_8.decode(message).toString());
            }
        });
        session.stop(Deadline.immediate());

        session.send("too late".getBytes(java.nio.charset.StandardCharsets.UTF_8));

        assertThat(failed).hasValue("too late");
    }

    @Test
    void theSelectStrategyIsAskedForOneWakeupActionPerSelector() throws Exception {
        AtomicInteger asked = new AtomicInteger();
        worker = new IOWorkerImpl("one-wakeup", IOWorkersGroupSettings.builder().id("one-wakeup").build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().selectStrategy(new WakeupSelectStrategy(10) {
                    @Override
                    public Runnable wakeupAction(Selector selector) {
                        asked.incrementAndGet();
                        return super.wakeupAction(selector);
                    }
                }).build()).start();

        for (int i = 0; i < 3; i++) {
            registerOtherSession(worker, new CountingListener());
        }

        assertThat(asked).hasValue(1);
    }

    /**
     * The defect this class was written for: an IO thread held inside {@code onRead} past the stop deadline used to be
     * left running - {@code stop} logged a warning, closed the selector under it and returned as though it had
     * stopped, which is how a memory mapped store came to be unmapped while a read was still being delivered into it.
     *
     * <p>The deadline given here has to be one that has <em>not</em> run out by the time the join is reached, which is
     * what makes the defect visible: with an exhausted deadline the old code called {@code Thread.join(0)} and waited
     * for ever, accidentally doing the right thing. Both are wrong, and the second is the hang seen in the field.
     */
    @Test
    void aWorkerStillInsideACallbackIsDeadBeforeStopReturns() throws Exception {
        CountDownLatch enteredCallback = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        BlockingListener listener = new BlockingListener(enteredCallback, releaseCallback);

        startWorker("blocked-callback-worker");
        registerSession(listener);
        writeToPeer("wake the worker up");

        assertThat(enteredCallback.await(10, TimeUnit.SECONDS)).as("the IO thread is inside onRead").isTrue();
        // it stays there well past the deadline the stop below is given
        Thread releaser = new Thread(() -> {
            try {
                Thread.sleep(2_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            releaseCallback.countDown();
        }, "callback-releaser");
        releaser.setDaemon(true);
        releaser.start();

        worker.stop(Deadline.of(Duration.ofMillis(200)));

        assertThat(listener.callbackReturned).as("the callback the IO thread was running has finished").isTrue();
        assertThat(worker.isThreadAlive()).as("the IO thread outlived the stop that returned").isFalse();
    }

    /**
     * A worker stopped from one of its own callbacks cannot wait for itself: the thread only leaves the run loop once
     * that callback unwinds, so a join would never return. Nothing is released under a live thread either - the caller
     * <em>is</em> that thread.
     */
    @Test
    void stopCalledFromItsOwnIOThreadDoesNotWaitForItself() throws Exception {
        AtomicLong stopDurationInMillis = new AtomicLong(-1);
        CountDownLatch stopped = new CountDownLatch(1);

        startWorker("self-stopping-worker");
        IOWorkerImpl stoppingWorker = worker;
        registerSession((IOEventsListener) (session, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            long startInNanos = System.nanoTime();
            stoppingWorker.stop(Deadline.of(GENEROUS_DEADLINE));
            stopDurationInMillis.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startInNanos));
            stopped.countDown();
        });
        writeToPeer("stop yourself");

        assertThat(stopped.await(30, TimeUnit.SECONDS)).as("the worker stopped itself").isTrue();
        assertThat(stopDurationInMillis.get())
                .as("stopping from the IO thread must not wait for the thread the caller is on")
                .isLessThan(GENEROUS_DEADLINE.dividedBy(2).toMillis());
    }

    @Test
    void aWorkerStoppedFromItsOwnIOThreadDisconnectsItsSessionsAndClosesItsSelector() throws Exception {
        startWorker("self-stopping-worker");
        IOWorkerImpl stoppingWorker = worker;
        IOSession session = registerSession(new CountingListener());

        session.processTask(() -> stoppingWorker.stop(Deadline.immediate()));

        assertThat(session.whenDisconnected().toCompletableFuture()).succeedsWithin(Duration.ofSeconds(10));
        await().atMost(Duration.ofSeconds(10)).until(() -> !stoppingWorker.isThreadAlive());
        assertThat(stoppingWorker.getSelector().isOpen()).isFalse();
    }

    @Test
    void aWorkerStoppedByAnInterruptedThreadIsDeadBeforeStopReturns() throws Exception {
        startWorker("interrupted-stop-worker");
        IOSession session = registerSession(new CountingListener());

        Thread.currentThread().interrupt();
        worker.stop(Deadline.immediate());
        boolean stillInterrupted = Thread.interrupted();

        assertThat(worker.isThreadAlive()).as("the IO thread outlived the stop that returned").isFalse();
        assertThat(stillInterrupted).as("the caller still sees its interruption").isTrue();
        assertThat(session.whenDisconnected().toCompletableFuture()).isCompleted();
    }

    @Test
    void twoIOThreadsStoppingEachOthersWorkersFromOnReadBothEnd() throws Exception {
        CyclicBarrier bothInACallback = new CyclicBarrier(2);
        startWorker("stopping-the-other");
        IOWorkerImpl otherWorker = startOtherWorker("stopping-the-other-too");
        IOSession session = registerSession(stoppingOnRead(otherWorker, bothInACallback));
        IOSession otherSession = registerOtherSession(otherWorker, stoppingOnRead(worker, bothInACallback));

        writeToPeer("stop the other");
        ((SocketChannel) otherChannels.get(1)).write(ByteBuffer.wrap(new byte[]{1}));

        assertBothEnd(otherWorker, session, otherSession);
    }

    @Test
    void twoIOThreadsStoppingEachOthersWorkersFromATaskBothEnd() throws Exception {
        CyclicBarrier bothInACallback = new CyclicBarrier(2);
        startWorker("stopping-the-other");
        IOWorkerImpl otherWorker = startOtherWorker("stopping-the-other-too");
        IOSession session = registerSession(new CountingListener());
        IOSession otherSession = registerOtherSession(otherWorker, new CountingListener());

        session.processTask(() -> stopOnceBothAreInACallback(otherWorker, bothInACallback));
        otherSession.processTask(() -> stopOnceBothAreInACallback(worker, bothInACallback));

        assertBothEnd(otherWorker, session, otherSession);
    }

    private void assertBothEnd(IOWorkerImpl otherWorker, IOSession session, IOSession otherSession) {
        assertThat(session.whenDisconnected().toCompletableFuture()).succeedsWithin(Duration.ofSeconds(10));
        assertThat(otherSession.whenDisconnected().toCompletableFuture()).succeedsWithin(Duration.ofSeconds(10));
        await().atMost(Duration.ofSeconds(10)).until(() -> !worker.isThreadAlive() && !otherWorker.isThreadAlive());
    }

    private static IOEventsListener stoppingOnRead(IOWorkerImpl stopped, CyclicBarrier bothInACallback) {
        return (session, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            stopOnceBothAreInACallback(stopped, bothInACallback);
        };
    }

    private static void stopOnceBothAreInACallback(IOWorkerImpl stopped, CyclicBarrier bothInACallback) {
        try {
            bothInACallback.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        stopped.stop(Deadline.immediate());
    }

    /**
     * A session stopped from inside its own read callback, which is how a protocol usually ends one - a Logout arrives
     * and the handler takes the connection down.
     *
     * <p>Neither wait {@link IOSessionImpl#stop} makes can be satisfied by another thread there: the read flag it
     * watches is the read on the stack, and the write queue it watches is drained by this very thread. Waiting them
     * out parks the IO worker for the whole deadline - and with it every other session on that thread - to flush
     * nothing. So the stop has to come back promptly however generous the deadline is.
     */
    @Test
    void stoppingASessionFromItsOwnReadCallbackDoesNotWaitOutTheDeadline() throws Exception {
        AtomicLong stopDurationInMillis = new AtomicLong(-1);
        CountDownLatch stopped = new CountDownLatch(1);

        startWorker("self-stopping-session-worker");
        registerSession((IOEventsListener) (session, message, localReceiveTimeInNanos) -> {
            message.position(message.limit());
            long startInNanos = System.nanoTime();
            session.stop(Deadline.of(GENEROUS_DEADLINE));
            stopDurationInMillis.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startInNanos));
            stopped.countDown();
        });
        writeToPeer("close yourself");

        assertThat(stopped.await(30, TimeUnit.SECONDS)).as("the session stopped itself").isTrue();
        assertThat(stopDurationInMillis.get())
                .as("stopping from the IO thread must not wait out the %s deadline", GENEROUS_DEADLINE)
                .isLessThan(GENEROUS_DEADLINE.dividedBy(2).toMillis());
    }

    /**
     * A protocol handler usually carries on after asking to close, recording the message that asked for it: the
     * connection, and what {@code onDisconnected} tears down, must still be there until {@code onRead} returns.
     */
    @Test
    void aSessionStoppedFromItsOwnReadCallbackClosesOnceTheCallbackReturns() throws Exception {
        AtomicBoolean insideOnRead = new AtomicBoolean();
        AtomicBoolean connectedAfterStop = new AtomicBoolean();
        AtomicBoolean disconnectedInsideOnRead = new AtomicBoolean();
        CountDownLatch disconnected = new CountDownLatch(1);

        startWorker("stop-inside-read-worker");
        IOSession session = registerSession(new IOEventsListener() {
            @Override
            public void onRead(IOSession ioSession, ByteBuffer message, long localReceiveTimeInNanos) {
                insideOnRead.set(true);
                message.position(message.limit());
                ioSession.stop(Deadline.immediate());
                connectedAfterStop.set(ioSession.isConnected());
                insideOnRead.set(false);
            }

            @Override
            public void onDisconnected(IOSession ioSession) {
                disconnectedInsideOnRead.set(insideOnRead.get());
                disconnected.countDown();
            }
        });
        writeToPeer("close once done");

        assertThat(disconnected.await(10, TimeUnit.SECONDS)).as("the session is disconnected").isTrue();
        assertThat(connectedAfterStop).as("still connected for the rest of onRead").isTrue();
        assertThat(disconnectedInsideOnRead).as("onDisconnected is not called from inside onRead").isFalse();
        assertThat(session.isConnected()).isFalse();
        assertThat(peer.read(ByteBuffer.allocate(1))).as("the peer sees the socket closed").isEqualTo(-1);
    }

    /**
     * The same contract with nothing exotic holding the thread: a session being read continuously while stop is
     * called, which is the shape of a connector shut down under load.
     */
    @Test
    void noIOThreadOutlivesAStopUnderLoad() throws Exception {
        CountingListener listener = new CountingListener();

        startWorker("loaded-worker");
        registerSession(listener);

        AtomicBoolean sending = new AtomicBoolean(true);
        AtomicReference<Exception> producerFailure = new AtomicReference<>();
        Thread producer = new Thread(() -> {
            ByteBuffer payload = ByteBuffer.allocate(512);
            while (sending.get()) {
                try {
                    payload.clear();
                    peer.write(payload);
                } catch (IOException e) {
                    return; // the socket went away under us, which is the point of the test
                } catch (RuntimeException e) {
                    producerFailure.set(e);
                    return;
                }
            }
        }, "io-worker-test-producer");
        producer.setDaemon(true);
        producer.start();

        await().atMost(Duration.ofSeconds(10)).until(() -> listener.bytesRead.get() > 0);

        worker.stop(Deadline.of(Duration.ofSeconds(2)));

        assertThat(worker.isThreadAlive()).as("the IO thread outlived a stop under load").isFalse();
        sending.set(false);
        producer.join(TimeUnit.SECONDS.toMillis(5));
        assertThat(producerFailure).hasValue(null);
    }

    /**
     * {@code TimerSlackAwareBackoffIdleStrategy} narrows the OS timer slack of whichever thread calls {@code prctl},
     * so its {@code assignToThread} is only worth anything when the IO thread itself makes the call, before it starts
     * parking. Nothing else can do it on that thread's behalf - which is why this asserts who called, not just that
     * someone did.
     */
    @Test
    void theSelectStrategyIsAssignedToTheIOThreadBeforeItSelects() {
        AtomicReference<Thread> assignedThread = new AtomicReference<>();
        AtomicReference<Thread> callingThread = new AtomicReference<>();
        AtomicBoolean assignedBeforeFirstIdle = new AtomicBoolean();
        AtomicInteger idleCount = new AtomicInteger();

        IdleStrategy recordingIdleStrategy = new IdleStrategy() {
            @Override
            public void idle(int workCount) {
                idleCount.incrementAndGet();
                Thread.onSpinWait();
            }

            @Override
            public void idle() {
                idleCount.incrementAndGet();
                Thread.onSpinWait();
            }

            @Override
            public void reset() {
                // nothing to do
            }

            @Override
            public void assignToThread(Thread thread) {
                assignedBeforeFirstIdle.set(idleCount.get() == 0);
                assignedThread.set(thread);
                callingThread.set(Thread.currentThread());
            }
        };

        String name = "timer-slack-worker";
        worker = new IOWorkerImpl(name, IOWorkersGroupSettings.builder().id(name).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder()
                        .selectStrategy(new IdleStrategySelectStrategy(() -> recordingIdleStrategy))
                        .build());
        worker.start();

        await().atMost(Duration.ofSeconds(10)).until(() -> assignedThread.get() != null);

        assertThat(callingThread.get())
                .as("the IO thread has to make the call itself - prctl sets the slack of the calling thread")
                .isSameAs(assignedThread.get());
        assertThat(assignedThread.get().getName()).contains(name);
        assertThat(assignedBeforeFirstIdle).as("assigned before the loop ever idles").isTrue();
    }

    /**
     * A group shares its configured select strategy, but an idle strategy holds the backoff state of one thread and
     * wakes only the thread parked on it.
     */
    @Test
    void eachIOThreadOfAGroupIdlesOnItsOwnIdleStrategy() {
        Map<IdleStrategy, Thread> assignedThreads = new ConcurrentHashMap<>();
        IOWorkersGroupSettings.IOThreadGroup threadGroup = IOWorkersGroupSettings.IOThreadGroup.builder()
                .selectStrategy(new IdleStrategySelectStrategy(() -> new BackoffIdleStrategy() {
                    @Override
                    public void assignToThread(Thread thread) {
                        assignedThreads.put(this, thread);
                    }
                }))
                .build();
        IOWorkersGroupSettings settings = IOWorkersGroupSettings.builder().id("shared-group").build();
        worker = new IOWorkerImpl("first", settings, threadGroup).start();
        IOWorkerImpl second = new IOWorkerImpl("second", settings, threadGroup).start();
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> assignedThreads.size() == 2);

            assertThat(new HashSet<>(assignedThreads.values())).hasSize(2);
        } finally {
            second.stop(Deadline.immediate());
        }
    }

    /**
     * Incoming data signals nothing to a polling loop, so a strategy that waits to be told with no timeout waits for
     * good on a quiet thread, and the worker silently stops selecting. Refused where it is configured, which is the only
     * point at which it still looks like a mistake rather than a hang.
     */
    @Test
    void anUntimedWaitNotifyIdleStrategyIsRefusedRatherThanLeftToStallTheWorker() {
        assertThatThrownBy(() -> new IdleStrategySelectStrategy(WaitNotifyIdleStrategy::new))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("WaitNotifyIdleStrategy")
                .hasMessageContaining("stop");

        assertThatCode(() -> new IdleStrategySelectStrategy(() -> new TimedWaitNotifyIdleStrategy(Duration.ofMillis(1))))
                .as("its wait is bounded, so readiness is still polled")
                .doesNotThrowAnyException();

        assertThatThrownBy(() -> new IdleStrategySelectStrategy(null))
                .isInstanceOf(NullPointerException.class);

        assertThatThrownBy(() -> new IdleStrategySelectStrategy(() -> null))
                .isInstanceOf(NullPointerException.class);

        assertThatCode(() -> new IdleStrategySelectStrategy(BusySpinIdleStrategy::getInstance))
                .doesNotThrowAnyException();
    }

    /**
     * The park is far longer than the await, so a task can only run in time if submitting it cut the park short.
     */
    @Test
    void aTaskSubmittedFromAnotherThreadWakesAParkedIdleStrategy() throws Exception {
        long thirtySeconds = TimeUnit.SECONDS.toNanos(30);
        String name = "parked-worker";
        worker = new IOWorkerImpl(name, IOWorkersGroupSettings.builder().id(name).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder()
                        .selectStrategy(new IdleStrategySelectStrategy(() -> new BackoffIdleStrategy(0, 0, thirtySeconds, thirtySeconds)))
                        .build());
        worker.start();
        AtomicReference<Thread> ioThread = new AtomicReference<>();
        IOSession session = registerSession(new CountingListener() {
            @Override
            public void onConnected(IOSession session) {
                ioThread.set(Thread.currentThread());
            }
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> ioThread.get() != null);

        for (int i = 0; i < 3; i++) {
            await().atMost(Duration.ofSeconds(10)).until(() -> ioThread.get().getState() == Thread.State.TIMED_WAITING);
            CountDownLatch ran = new CountDownLatch(1);
            session.processTask(ran::countDown);
            assertThat(ran.await(5, TimeUnit.SECONDS)).as("task %d ran before the park expired", i).isTrue();
        }
    }

    /**
     * An {@code onRead} that holds the IO thread for as long as the test tells it to, and does not let an interrupt
     * cut it short - a callback doing real work, blocked on a lock or a disk write, behaves this way.
     */
    private static class BlockingListener implements IOEventsListener {
        private final CountDownLatch entered;
        private final CountDownLatch release;
        private final AtomicBoolean callbackReturned = new AtomicBoolean();

        BlockingListener(CountDownLatch entered, CountDownLatch release) {
            this.entered = entered;
            this.release = release;
        }

        @Override
        public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
            message.position(message.limit());
            entered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            callbackReturned.set(true);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static class FiftyBytesBuilder implements IOWriter.ByteBufferBuilder {
        @Override
        public ByteBuffer build() {
            return ByteBuffer.allocate(50).put(new byte[50]);
        }

        @Override
        public int getEstimatedByteBufferSize() {
            return 50;
        }

        @Override
        public boolean isPooledByteBuffer() {
            return false;
        }
    }

    private static class CountingListener implements IOEventsListener {
        private final AtomicLong bytesRead = new AtomicLong();

        @Override
        public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
            bytesRead.addAndGet(message.remaining());
            message.position(message.limit());
        }
    }
}
