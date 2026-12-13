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
package org.lolaf.betty.benchmarks.busypoll;

import org.lolaf.betty.api.Server;
import org.lolaf.betty.api.ServerBuilder;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkerLoadBalancer;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.lb.NapIdLoadBalancer;
import org.lolaf.betty.api.settings.IOBufferPoolSettings;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.SelectStrategy;
import org.lolaf.betty.benchmarks.CorePinning;
import org.lolaf.ringos.Deadline;
import org.lolaf.ringos.clib.CLibraryApi;
import org.lolaf.ringos.threading.FastThreadLocalThread;

import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * Echo server under test. Serves one client run and exits once the client has disconnected, after printing where each IO
 * thread ran and what the host spent per message while the client measured.
 */
public final class BusyPollServer {

    private static final Duration REBALANCE_INTERVAL = Duration.ofMillis(500);
    private static final int WRITE_BUFFERS = 128;
    private static final String NOT_PINNED = "-";

    private BusyPollServer() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 9) {
            throw new IllegalArgumentException("usage: BusyPollServer <address> <port> <SPIN|WAKEUP|BUSY_POLL> "
                    + "<DEFAULT|NAPI_ID|NAPI_ID_PINNING> <busy poll micros> <io threads> <io cores, comma separated, or -> "
                    + "<seconds before measuring> <seconds measured>");
        }
        int[] ioCores = args[6].equals(NOT_PINNED) ? new int[0] : Arrays.stream(args[6].split(",")).mapToInt(Integer::parseInt).toArray();
        Duration busyPollTime = Duration.ofNanos(TimeUnit.MICROSECONDS.toNanos(Long.parseLong(args[4])));

        EchoListener echoListener = new EchoListener();
        IOWorkersGroup ioWorkersGroup = ioWorkersGroup(ServerMode.valueOf(args[2]).selectStrategy(busyPollTime),
                ServerBalancer.valueOf(args[3]).getLoadBalancer(), Integer.parseInt(args[5]), ioCores);
        Server server = ServerBuilder.builder()
                .id("busy-poll-server")
                .bindAddress(new InetSocketAddress(args[0], Integer.parseInt(args[1])))
                .ioWorkersGroup(ioWorkersGroup)
                .ioSettings(ioSettings())
                .ioEventsListener(echoListener)
                .build()
                .newInstance()
                .start();
        System.out.println("READY");

        echoListener.firstConnected.await();
        TimeUnit.SECONDS.sleep(Long.parseLong(args[7]));
        HostCounters before = HostCounters.read();
        long messagesBefore = echoListener.echoedMessages.sum();
        TimeUnit.SECONDS.sleep(Long.parseLong(args[8]));
        HostCounters after = HostCounters.read();
        double messages = echoListener.echoedMessages.sum() - messagesBefore;
        String placement = placementOf(ioWorkersGroup);

        echoListener.allDisconnected.await();
        System.out.printf(Locale.ROOT, "RESULT %.0f,%.2f,%.2f,%s%n",
                messages / ((after.getNanoTime() - before.getNanoTime()) / 1e9),
                (after.getCpuMicros() - before.getCpuMicros()) / messages,
                (after.getBusyPolledPackets() - before.getBusyPolledPackets()) / messages, placement);
        server.stop(Deadline.of(Duration.ofSeconds(1)));
        System.exit(0);
    }

    private static IOWorkersGroup ioWorkersGroup(SelectStrategy selectStrategy, IOWorkerLoadBalancer loadBalancer,
                                                 int ioThreads, int[] ioCores) {
        AtomicInteger startedThreads = new AtomicInteger();
        return IOWorkersGroupSettings.builder()
                .id("busy-poll")
                .ioWorkerLoadBalancer(loadBalancer)
                .ioWorkersRebalanceInterval(REBALANCE_INTERVAL)
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                        .ioThreadCount(ioThreads)
                        .selectStrategy(selectStrategy)
                        .threadFactory(ioLoop -> ioCores.length == 0 ? new FastThreadLocalThread(ioLoop)
                                : pinnedThread(ioLoop, ioCores[startedThreads.getAndIncrement()]))
                        .build())
                .build()
                .newInstance()
                .start();
    }

    private static Thread pinnedThread(Runnable ioLoop, int core) {
        return new FastThreadLocalThread(() -> {
            CorePinning.pinCurrentThreadTo(core);
            ioLoop.run();
        });
    }

    /** For each IO thread, the cores it may run on and its number of sessions per NAPI ID. */
    private static String placementOf(IOWorkersGroup ioWorkersGroup) throws Exception {
        StringBuilder placement = new StringBuilder();
        for (IOWorker ioWorker : ioWorkersGroup.getIOWorkers()) {
            Map<Integer, Integer> sessionsByNapiId = new TreeMap<>();
            List<IOSession> sessions = ioWorker.getRegisteredSessions();
            for (IOSession session : sessions) {
                sessionsByNapiId.merge(NapIdLoadBalancer.napIdOf(session.getNetworkChannel()), 1, Integer::sum);
            }
            placement.append(sessions.isEmpty() ? "?" : coresOf(sessions.get(0))).append(sessionsByNapiId).append(' ');
        }
        return placement.toString().trim().replace(", ", "+");
    }

    private static String coresOf(IOSession session) throws Exception {
        CompletableFuture<BitSet> cores = new CompletableFuture<>();
        session.processTask(() -> cores.complete(CLibraryApi.get().getThreadAffinity()));
        BitSet allowed = cores.get(1, TimeUnit.SECONDS);
        return allowed.cardinality() == 1 ? "core" + allowed.nextSetBit(0) : "any";
    }

    private static IOSettings ioSettings() {
        return IOSettings.builder()
                .multiThreadedWriteAPICalls(false)
                .writeIoBufferPoolSettings(IOBufferPoolSettings.builder()
                        .multiThreadingAccessMode(IOBufferPoolSettings.MultiThreadingAccessMode.ONE_BORROWER_THREAD)
                        .zone(IOBufferPoolSettings.IOBufferPoolZone.builder()
                                .poolSize(WRITE_BUFFERS)
                                .bufferSize(BusyPollClient.MESSAGE_SIZE)
                                .build())
                        .build())
                .socketOptions(Map.of(StandardSocketOptions.TCP_NODELAY, true))
                .build();
    }

    private static final class EchoListener implements IOEventsListener {

        private final AtomicInteger connectedSessions;
        private final CountDownLatch firstConnected;
        private final CountDownLatch allDisconnected;
        private final LongAdder echoedMessages;

        private EchoListener() {
            this.connectedSessions = new AtomicInteger();
            this.firstConnected = new CountDownLatch(1);
            this.allDisconnected = new CountDownLatch(1);
            this.echoedMessages = new LongAdder();
        }

        @Override
        public void onConnected(IOSession session) {
            connectedSessions.incrementAndGet();
            firstConnected.countDown();
        }

        @Override
        public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
            while (message.remaining() >= BusyPollClient.MESSAGE_SIZE) {
                ByteBuffer echo = session.borrow(BusyPollClient.MESSAGE_SIZE);
                for (int i = 0; i < BusyPollClient.MESSAGE_SIZE; i += Long.BYTES) {
                    echo.putLong(message.getLong());
                }
                session.send(echo, true);
                echoedMessages.increment();
            }
        }

        /** The client ends its run by resetting its connections, so only an error before that tells something. */
        @Override
        public void onError(IOSession session, Exception error) {
            System.err.println("ERROR " + session.getId() + " " + error);
        }

        @Override
        public void onDisconnected(IOSession session) {
            if (connectedSessions.decrementAndGet() == 0) {
                allDisconnected.countDown();
            }
        }
    }
}
