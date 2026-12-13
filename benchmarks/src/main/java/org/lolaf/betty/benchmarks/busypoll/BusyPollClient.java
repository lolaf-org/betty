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

import org.lolaf.betty.benchmarks.CorePinning;

import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Load generator for {@link BusyPollServer}: one message in flight per connection, timed from send to echo. It spins on
 * plain non-blocking sockets and uses no betty code, so its own cost is the same whatever the server runs.
 */
public final class BusyPollClient {

    static final int MESSAGE_SIZE = 64;

    private static final int MAX_SAMPLES_PER_THREAD = 12_000_000;
    private static final long SETTLE_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final String ANY_PORT = "-";

    private BusyPollClient() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 8) {
            throw new IllegalArgumentException("usage: BusyPollClient <address> <port> <connections> <gap micros> "
                    + "<warmup seconds> <measure seconds> <cores, comma separated> <local ports, comma separated, or ->");
        }
        InetSocketAddress server = new InetSocketAddress(args[0], Integer.parseInt(args[1]));
        int[] cores = Arrays.stream(args[6].split(",")).mapToInt(Integer::parseInt).toArray();
        int[] localPorts = args[7].equals(ANY_PORT) ? new int[Integer.parseInt(args[2])]
                : Arrays.stream(args[7].split(",")).limit(Integer.parseInt(args[2])).mapToInt(Integer::parseInt).toArray();
        long gapNanos = TimeUnit.MICROSECONDS.toNanos(Long.parseLong(args[3]));
        long measureNanos = TimeUnit.SECONDS.toNanos(Long.parseLong(args[5]));

        List<LoadThread> loadThreads = new ArrayList<>();
        for (int core : cores) {
            loadThreads.add(new LoadThread(core, gapNanos));
        }
        for (int i = 0; i < localPorts.length; i++) {
            loadThreads.get(i % cores.length).connections.add(new Connection(server, localPorts[i]));
        }
        long measureFrom = System.nanoTime() + TimeUnit.SECONDS.toNanos(Long.parseLong(args[4])) + SETTLE_NANOS;
        ExecutorService executor = Executors.newFixedThreadPool(cores.length);
        List<Future<int[]>> samples = new ArrayList<>();
        for (LoadThread loadThread : loadThreads) {
            samples.add(executor.submit(() -> loadThread.exchangeMessages(measureFrom, measureFrom + measureNanos)));
        }
        int[] roundTripNanos = new int[0];
        for (Future<int[]> threadSamples : samples) {
            int alreadyCollected = roundTripNanos.length;
            roundTripNanos = Arrays.copyOf(roundTripNanos, alreadyCollected + threadSamples.get().length);
            System.arraycopy(threadSamples.get(), 0, roundTripNanos, alreadyCollected, threadSamples.get().length);
        }
        executor.shutdown();
        Arrays.sort(roundTripNanos);
        System.out.printf(Locale.ROOT, "%.0f,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f%n", roundTripNanos.length / (measureNanos / 1e9),
                micros(roundTripNanos, 0.1), micros(roundTripNanos, 0.5), micros(roundTripNanos, 0.9),
                micros(roundTripNanos, 0.99), micros(roundTripNanos, 0.999), micros(roundTripNanos, 1));
    }

    private static double micros(int[] sortedNanos, double percentile) {
        int index = Math.max(0, (int) Math.ceil(percentile * sortedNanos.length) - 1);
        return sortedNanos[index] / 1000.0;
    }

    private static final class LoadThread {

        private final int core;
        private final long gapNanos;
        private final List<Connection> connections;
        private final SplittableRandom random;
        private final int[] roundTripNanos;
        private int samples;

        private LoadThread(int core, long gapNanos) {
            this.core = core;
            this.gapNanos = gapNanos;
            this.connections = new ArrayList<>();
            this.random = new SplittableRandom(core);
            this.roundTripNanos = new int[MAX_SAMPLES_PER_THREAD];
        }

        private int[] exchangeMessages(long measureFrom, long measureTo) throws IOException {
            CorePinning.pinCurrentThreadTo(core);
            Connection[] polled = connections.toArray(new Connection[0]);
            // no gap while warming up, or a slow rate would be measured before the JIT has compiled
            long pacedFrom = measureFrom - SETTLE_NANOS;
            long now = System.nanoTime();
            while (now - measureTo < 0) {
                for (Connection connection : polled) {
                    now = System.nanoTime();
                    if (connection.awaitingEcho && connection.isEchoReceived()) {
                        now = System.nanoTime();
                        record(now, connection.sentAt, measureFrom, measureTo);
                        connection.sendAt = now - pacedFrom < 0 || gapNanos == 0 ? now
                                : connection.sentAt + gapNanos / 2 + random.nextLong(gapNanos);
                    }
                    if (!connection.awaitingEcho && now - connection.sendAt >= 0) {
                        connection.send(now);
                    }
                }
            }
            for (Connection connection : polled) {
                connection.channel.close();
            }
            return Arrays.copyOf(roundTripNanos, samples);
        }

        private void record(long now, long sentAt, long measureFrom, long measureTo) {
            if (now - measureFrom >= 0 && now - measureTo < 0 && samples < MAX_SAMPLES_PER_THREAD) {
                roundTripNanos[samples++] = (int) Math.min(Integer.MAX_VALUE, now - sentAt);
            }
        }
    }

    private static final class Connection {

        private final SocketChannel channel;
        private final ByteBuffer message;
        private boolean awaitingEcho;
        private long sentAt;
        private long sendAt;

        private Connection(InetSocketAddress server, int localPort) throws IOException {
            this.message = ByteBuffer.allocateDirect(MESSAGE_SIZE);
            this.channel = SocketChannel.open();
            // a reset instead of a lingering socket, so that the next run can bind the same port
            channel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            channel.setOption(StandardSocketOptions.SO_LINGER, 0);
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            channel.bind(new InetSocketAddress(localPort));
            channel.connect(server);
            channel.configureBlocking(false);
            this.awaitingEcho = false;
            this.sendAt = System.nanoTime();
        }

        private void send(long now) throws IOException {
            sentAt = now;
            awaitingEcho = true;
            message.clear();
            while (message.hasRemaining()) {
                channel.write(message);
            }
            message.clear();
        }

        private boolean isEchoReceived() throws IOException {
            if (channel.read(message) < 0) {
                throw new EOFException("Server closed the connection");
            }
            awaitingEcho = message.hasRemaining();
            return !awaitingEcho;
        }
    }
}
