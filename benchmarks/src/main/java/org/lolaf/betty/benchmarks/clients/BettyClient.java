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
package org.lolaf.betty.benchmarks.clients;

import org.lolaf.betty.api.Client;
import org.lolaf.betty.api.ClientBuilder;
import org.lolaf.ringos.Deadline;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWriter;
import org.lolaf.betty.api.settings.IOBufferPoolSettings;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.BusyPollSelectStrategy;
import org.lolaf.betty.api.ss.IdleStrategySelectStrategy;
import org.lolaf.betty.api.ss.SelectStrategy;
import org.lolaf.betty.api.ss.WakeupSelectStrategy;
import org.lolaf.betty.api.stats.IOBufferPoolStats;
import org.lolaf.betty.benchmarks.impl.AbstractClientBenchmark;
import org.lolaf.betty.benchmarks.impl.BenchmarkServer;
import org.lolaf.betty.benchmarks.impl.ClientSettings;
import org.lolaf.betty.benchmarks.impl.SendMethod;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.benchmarks.CorePinning;
import org.lolaf.ringos.idling.BusySpinIdleStrategy;
import org.lolaf.ringos.threading.FastThreadLocalThread;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.State;

import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;

@Slf4j
@State(Scope.Benchmark)
public class BettyClient extends AbstractClientBenchmark {

    private static final IOWriter.MessageSentCallback<Object> LOG_FAILURE = (message, sendingError, context) -> {
        if (sendingError != null) {
            log.error("Failed to send", sendingError);
        }
    };

    private final FilledBufferBuilder[] builders;
    private int nextBuilder;
    private Client client;

    /**
     * This client answers reads from the IO thread, so the setting decides whether every answer goes straight to the
     * socket or takes a ring round trip. One value by default: pass {@code -p orderedWrites=false,true} to compare.
     */
    @Param({"false"})
    boolean orderedWrites;

    /**
     * One value by default, as no other client has these: pass {@code -p sendMethod=BUFFER,CALLBACK,BUILDER} to compare.
     */
    @Param({"BUFFER"})
    SendMethod sendMethod;

    public BettyClient() {
        // more than the session can hold back, so that none is reused before it is written
        this.builders = new FilledBufferBuilder[2 * IO_WRITE_BUFFER_POOL_SIZE];
        Arrays.setAll(builders, i -> new FilledBufferBuilder());
    }

    private static SelectStrategy getSelectStrategy(ClientSettings clientSettings) {
        switch (clientSettings) {
            case BUSY_SPIN:
                return new IdleStrategySelectStrategy(BusySpinIdleStrategy::getInstance);
            case BUSY_POLL:
                return new BusyPollSelectStrategy();
            default:
                return new WakeupSelectStrategy(1);
        }
    }

    private static IOEventsListener getAnswerListener(SendMethod sendMethod, BettyClient client) {
        switch (sendMethod) {
            case CALLBACK:
                return (session, message, localReceiveTimeInNanos) ->
                        session.send(copyPackets(session, message), null, LOG_FAILURE, true);
            case BUILDER:
                return (session, message, localReceiveTimeInNanos) ->
                        session.send(client.nextBuilderOf(copyPackets(session, message)), null, LOG_FAILURE);
            default:
                return (session, message, localReceiveTimeInNanos) -> session.send(copyPackets(session, message), true);
        }
    }

    private static ByteBuffer copyPackets(IOSession session, ByteBuffer message) {
        ByteBuffer outBuffer = session.borrow(message.remaining());
        while (message.remaining() >= BenchmarkServer.PACKET_SIZE) {
            outBuffer.putLong(message.getLong()).putLong(message.getLong());
        }
        return outBuffer;
    }

    private FilledBufferBuilder nextBuilderOf(ByteBuffer filled) {
        FilledBufferBuilder builder = builders[nextBuilder];
        nextBuilder = (nextBuilder + 1) % builders.length;
        builder.filled = filled;
        return builder;
    }

    @Override
    public boolean isSupported(ClientSettings settings) {
        return true;
    }

    @Override
    public void setupClient(ClientSettings clientSettings) {
        client = ClientBuilder.builder()
                .connectAddress(BenchmarkServer.CONNECT_ADDRESS)
                .ioSettings(IOSettings.builder()
                        .orderedWrites(orderedWrites)
                        .multiThreadedWriteAPICalls(false)
                        .readBufferSize(READ_BUFFER_SIZE)
                        .tasksRingBufferSize(IO_WRITE_BUFFER_POOL_SIZE)
                        .writeIoBufferPoolSettings(IOBufferPoolSettings.builder()
                                .multiThreadingAccessMode(IOBufferPoolSettings.MultiThreadingAccessMode.ONE_BORROWER_THREAD)
                                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder()
                                        .poolSize(IO_WRITE_BUFFER_POOL_SIZE)
                                        .bufferSize(IO_WRITE_BUFFER_SIZE)
                                        .build())
                                .ioBufferPoolStatsProvider((s, p) -> new IOBufferPoolStats.LoggingIOBufferPoolStats())
                                .build())
                        .socketOptions(Map.of(StandardSocketOptions.TCP_NODELAY, true))
                        .build())
                .ioWorkersGroup(IOWorkersGroupSettings.builder()
                        .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                                .threadFactory(FastThreadLocalThreadWithAffinity::new)
                                .selectStrategy(getSelectStrategy(clientSettings)).build())
                        .build().newInstance())
                .ioEventsListener(getAnswerListener(sendMethod, this))
                .build().newInstance().start();
    }

    private static final class FilledBufferBuilder implements IOWriter.ByteBufferBuilder {

        private ByteBuffer filled;

        @Override
        public ByteBuffer build() {
            return filled;
        }

        @Override
        public boolean isPooledByteBuffer() {
            return true;
        }

        @Override
        public int getEstimatedByteBufferSize() {
            return filled.position();
        }
    }

    private static final class FastThreadLocalThreadWithAffinity extends FastThreadLocalThread {

        public FastThreadLocalThreadWithAffinity(Runnable target) {
            super(() -> {
                log.info("Setting IO core affinity to core {}", IO_THREAD_CORE_AFFINITY);
                CorePinning.pinCurrentThreadTo(AbstractClientBenchmark.IO_THREAD_CORE_AFFINITY);
                target.run();
            });
        }
    }

    @Override
    public void shutdownClient() {
        client.stop(Deadline.of(Duration.ofSeconds(1)));
    }
}