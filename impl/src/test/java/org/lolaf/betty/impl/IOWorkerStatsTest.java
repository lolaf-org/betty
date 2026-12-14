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

import org.junit.jupiter.api.Test;
import org.lolaf.betty.api.ServerBuilder;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkerLoadBalancer;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.lb.MinIOThreadLoadSessionLoadBalancer;
import org.lolaf.betty.api.lb.MinRegisteredSessionLoadBalancer;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.stats.IOWorkerStats;
import org.lolaf.ringos.Deadline;

import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.greaterThan;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

class IOWorkerStatsTest extends AbstractTest {

    private static final Duration RESOLUTION = Duration.ofMillis(50);
    private static final int QUEUE_SIZE = 4;

    private final AtomicInteger collections;
    private final AtomicLong readTime;
    private final List<String> calls;
    private final List<IOWorker> fullWritesQueues;
    private final List<IOWorker> fullTasksQueues;
    private volatile boolean failing;
    private IOWorkersGroup serverGroup;

    IOWorkerStatsTest() {
        this.collections = new AtomicInteger();
        this.readTime = new AtomicLong();
        this.calls = new CopyOnWriteArrayList<>();
        this.fullWritesQueues = new CopyOnWriteArrayList<>();
        this.fullTasksQueues = new CopyOnWriteArrayList<>();
        this.failing = false;
    }

    @Test
    void statisticsAreCollectedPeriodically() {
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);

        await().untilAtomic(collections, greaterThan(5));
    }

    @Test
    void statisticsStopWhenDisabledAndGoOnWhenEnabledAgain() {
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);
        await().untilAtomic(collections, greaterThan(2));

        server.enableIOWorkerStats(false);
        assertNoMoreCollections();

        server.enableIOWorkerStats(true);
        int collectionsBefore = collections.get();
        await().untilAsserted(() -> assertThat(collections.get()).isGreaterThan(collectionsBefore + 2));
    }

    @Test
    void enablingStatisticsBeforeTheFirstStartDoesNothing() {
        server = serverBuilderWith(MinRegisteredSessionLoadBalancer.getInstance(), false).newInstance();

        server.enableIOWorkerStats(true);
        server.start();

        assertNoMoreCollections();
        assertThat(collections).hasValue(0);
    }

    @Test
    void enablingStatisticsAfterAStopDoesNotReportTheStoppedWorkers() {
        server = serverBuilderWith(MinRegisteredSessionLoadBalancer.getInstance(), false).newInstance();
        server.start();
        server.stop(Deadline.immediate());

        server.enableIOWorkerStats(true);

        assertNoMoreCollections();
        assertThat(collections).hasValue(0);
    }

    @Test
    void disablingStatisticsKeepsMeasuringTheLoadForTheBalancer() {
        connectWith(MinIOThreadLoadSessionLoadBalancer.getInstance(), true);
        await().untilAtomic(collections, greaterThan(2));

        server.enableIOWorkerStats(false);
        assertNoMoreCollections();

        IOWorker worker = serverGroup.getIOWorkers().get(0);
        double loadWhenDisabled = worker.getLoad();
        await().until(() -> {
            clientIOsession.send(new byte[512]);
            return worker.getLoad() != loadWhenDisabled;
        });

        server.enableIOWorkerStats(true);
        int collectionsBefore = collections.get();
        await().untilAsserted(() -> assertThat(collections.get()).isGreaterThan(collectionsBefore + 2));
    }

    @Test
    void measuringTheLoadDoesNotCallStatisticsThatAreOffByDefault() {
        connectWith(MinIOThreadLoadSessionLoadBalancer.getInstance(), false);

        assertNoMoreCollections();
        assertThat(collections).hasValue(0);
    }

    @Test
    void aFailingCollectionDoesNotStopTheNextOnes() {
        failing = true;
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);

        await().untilAtomic(collections, greaterThan(5));
    }

    @Test
    void statisticsEnabledFromOnConnectedMeasureThatSession() {
        ServerBuilder serverBuilder = serverBuilderWith(MinRegisteredSessionLoadBalancer.getInstance(), false).toBuilder()
                .ioStatsProvider(session -> operation -> System.nanoTime())
                .build();
        doAnswer(invocation -> {
            server.enableIOWorkerStats(true);
            return null;
        }).when(serverBuilder.getIoEventsListener()).onConnected(any());
        setupTestEnvAndWaitForConnections(getTestClientBuilder(), serverBuilder);

        await().until(() -> {
            clientIOsession.send(new byte[512]);
            return readTime.get() > 0;
        });
    }

    @Test
    void aCollectionReportsTheWorkerOnceAndEachOfItsSessions() throws Exception {
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);
        try (SocketChannel ignored = SocketChannel.open(new InetSocketAddress("localhost", port));
             SocketChannel ignoredToo = SocketChannel.open(new InetSocketAddress("localhost", port))) {
            await().until(() -> serverGroup.getIOWorkers().get(0).getRegisteredSessionsCount() == 3);

            calls.clear();
            int collectionsBefore = collections.get();
            await().untilAtomic(collections, greaterThan(collectionsBefore + 3));
        }

        String collection = String.join(" ", calls).split("start ")[2];
        assertThat(collection.trim().split(" ")).containsExactlyInAnyOrder("read", "read", "read", "accept", "connect", "keys", "end");
        assertThat(collection.trim()).endsWith("end");
    }

    @Test
    void aWorkerWithoutSessionsIsReportedToo() {
        server = serverBuilderWith(MinRegisteredSessionLoadBalancer.getInstance(), true).newInstance();
        server.start();

        await().until(() -> calls.contains("accept") && calls.contains("keys") && calls.contains("end"));
    }

    @Test
    void theLoadOfAWorkerWithoutSessionsCountsTheConnectionsItAccepts() {
        server = serverBuilderWith(MinIOThreadLoadSessionLoadBalancer.getInstance(), false).toBuilder()
                .remoteSessionsFilter((address, certificates) -> false).build().newInstance();
        server.start();

        await().until(() -> {
            SocketChannel.open(new InetSocketAddress("localhost", port)).close();
            return serverGroup.getIOWorkers().get(0).getLoad() > 0;
        });
    }

    @Test
    void aFullWritesQueueIsReportedOnceThenAgainWhenItFillsAgain() throws Exception {
        connectWithSmallQueueTo(1);

        fillQueueAndAwaitReport(() -> serverClientIOsession.send(new byte[8]), fullWritesQueues, 1);
        fillQueueAndAwaitReport(() -> serverClientIOsession.send(new byte[8]), fullWritesQueues, 2);

        assertThat(fullTasksQueues).isEmpty();
    }

    @Test
    void aFullTasksQueueIsReportedOnceThenAgainWhenItFillsAgain() throws Exception {
        connectWithSmallQueueTo(1);

        fillQueueAndAwaitReport(this::queueEmptyTask, fullTasksQueues, 1);
        fillQueueAndAwaitReport(this::queueEmptyTask, fullTasksQueues, 2);

        assertThat(fullWritesQueues).isEmpty();
    }

    @Test
    void aFullQueueIsReportedByTheWorkerTheSessionMovedTo() throws Exception {
        connectWithSmallQueueTo(2);
        IOWorker origin = serverGroup.getIOWorkers().stream()
                .filter(worker -> worker.getRegisteredSessions().contains(serverClientIOsession)).findFirst().orElseThrow();
        IOWorker target = serverGroup.getIOWorkers().stream().filter(worker -> worker != origin).findFirst().orElseThrow();
        origin.migrateIOSession(serverClientIOsession, target).get(10, TimeUnit.SECONDS);

        fillQueueAndAwaitReport(() -> serverClientIOsession.send(new byte[8]), fullWritesQueues, 1);

        assertThat(fullWritesQueues).containsExactly(target);
    }

    private void queueEmptyTask() {
        serverClientIOsession.processTask(() -> {
        });
    }

    private void fillQueueAndAwaitReport(Runnable queueOne, List<IOWorker> reports, int expectedReports) throws Exception {
        CountDownLatch ioThreadReleased = new CountDownLatch(1);
        CountDownLatch ioThreadBlocked = new CountDownLatch(1);
        serverClientIOsession.processTask(() -> {
            ioThreadBlocked.countDown();
            awaitRelease(ioThreadReleased);
        });
        Thread producer = new Thread(() -> IntStream.rangeClosed(0, QUEUE_SIZE).forEach(i -> queueOne.run()));
        try {
            assertThat(ioThreadBlocked.await(10, TimeUnit.SECONDS)).isTrue();
            producer.start();

            await().until(() -> reports.size() >= expectedReports);
            int collectionsBefore = collections.get();
            await().untilAtomic(collections, greaterThan(collectionsBefore + 3));
            assertThat(reports).hasSize(expectedReports);
        } finally {
            ioThreadReleased.countDown();
        }
        producer.join(10_000);
        assertThat(producer.isAlive()).isFalse();
        // or the task that blocks the IO thread next would find the queue full itself
        assertThat(serverClientIOsession.waitForAllMessagesSent(Deadline.of(Duration.ofSeconds(10)))).isTrue();
    }

    private static void awaitRelease(CountDownLatch released) {
        try {
            released.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void connectWithSmallQueueTo(int workers) {
        setupTestEnvAndWaitForConnections(getTestClientBuilder(),
                serverBuilderWith(MinRegisteredSessionLoadBalancer.getInstance(), true, workers).toBuilder()
                        .ioSettings(IOSettings.builder().multiThreadedWriteAPICalls(true).tasksRingBufferSize(QUEUE_SIZE).build())
                        .build());
    }

    private void assertNoMoreCollections() {
        await().pollDelay(RESOLUTION).until(() -> true);
        int collectionsBefore = collections.get();
        await().pollDelay(RESOLUTION.multipliedBy(6)).until(() -> true);
        assertThat(collections).hasValue(collectionsBefore);
    }

    private void connectWith(IOWorkerLoadBalancer loadBalancer, boolean enabledByDefault) {
        setupTestEnvAndWaitForConnections(getTestClientBuilder(), serverBuilderWith(loadBalancer, enabledByDefault));
    }

    private ServerBuilder serverBuilderWith(IOWorkerLoadBalancer loadBalancer, boolean enabledByDefault) {
        return serverBuilderWith(loadBalancer, enabledByDefault, 1);
    }

    private ServerBuilder serverBuilderWith(IOWorkerLoadBalancer loadBalancer, boolean enabledByDefault, int workers) {
        serverGroup = IOWorkersGroupSettings.builder()
                .id("stats-" + port)
                .ioWorkerLoadBalancer(loadBalancer)
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().ioThreadCount(workers).build())
                .workersLoadEMATimeWindow(Duration.ofMillis(500))
                .ioWorkerStatisticsProvider(worker -> new CountingStats(enabledByDefault))
                .build()
                .newInstance();
        return getTestServerBuilder().toBuilder().ioWorkersGroup(serverGroup).build();
    }

    private final class CountingStats implements IOWorkerStats {

        private final boolean enabledByDefault;

        private CountingStats(boolean enabledByDefault) {
            this.enabledByDefault = enabledByDefault;
        }

        @Override
        public Duration getStatsResolution() {
            return RESOLUTION;
        }

        @Override
        public boolean enabledByDefault() {
            return enabledByDefault;
        }

        @Override
        public void onStatsCollectionStart(IOWorker ioWorker, long statsTime) {
            collections.incrementAndGet();
            calls.add("start");
            if (failing) {
                throw new IllegalStateException("broken statistics");
            }
        }

        @Override
        public void onReadCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
            readTime.addAndGet(cpuTimeTakenInNanos);
            calls.add("read");
        }

        @Override
        public void onAcceptCPUTimeTaken(IOWorker ioWorker, long cpuTimeTakenInNanos) {
            calls.add("accept");
        }

        @Override
        public void onConnectCPUTimeTaken(IOWorker ioWorker, long cpuTimeTakenInNanos) {
            calls.add("connect");
        }

        @Override
        public void onSelectedKeysCount(IOWorker ioWorker, int selectedKeysCount) {
            calls.add("keys");
        }

        @Override
        public void onStatsCollectionEnd(IOWorker ioWorker) {
            calls.add("end");
        }

        @Override
        public void onSessionWritesRingBufferFull(IOWorker ioWorker, IOSession ioSession) {
            fullWritesQueues.add(ioWorker);
        }

        @Override
        public void onSessionTasksRingBufferFull(IOWorker ioWorker, IOSession ioSession) {
            fullTasksQueues.add(ioWorker);
        }
    }
}
