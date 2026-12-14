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
import org.lolaf.betty.api.ClientBuilder;
import org.lolaf.betty.api.ServerBuilder;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.lb.MinIOThreadLoadSessionLoadBalancer;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.settings.SSLSettings;
import org.lolaf.betty.api.settings.ServerSSLSettings;
import org.lolaf.betty.api.stats.IOWorkerStats;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class IOWorkerLoadTest extends AbstractTest {

    private static final int READ_MILLIS = 5;

    private static final int QUEUE_SIZE = 64;
    private static final int MESSAGES_PER_READ = 50 * QUEUE_SIZE;

    private final AtomicLong longestReadTime;
    private final AtomicLong totalWriteTime;

    IOWorkerLoadTest() {
        this.longestReadTime = new AtomicLong();
        this.totalWriteTime = new AtomicLong();
    }

    @Test
    void measuresASessionWhoseStatisticsAreTurnedOff() {
        connect(getTestClientBuilder(), getTestServerBuilder());

        server.enableIOStats(false);

        assertReadTimeIsMeasured();
    }

    @Test
    void measuresASecureSession() {
        connect(sslClientBuilder(), sslServerBuilder());

        assertReadTimeIsMeasured();
    }

    @Test
    void measuresASecureSessionHandedOverByADedicatedAcceptor() {
        connect(sslClientBuilder(), sslServerBuilder().toBuilder()
                .acceptorIoWorkerGroup(IOWorkersGroupSettings.builder().id("load-acceptor").build().newInstance())
                .build());

        assertReadTimeIsMeasured();
    }

    @Test
    void countsOnceTheWritesOfAReadThatOverflowsTheQueue() {
        connect(getTestClientBuilder(), getTestServerBuilder().toBuilder()
                .ioSettings(IOSettings.builder().orderedWrites(true).tasksRingBufferSize(QUEUE_SIZE).build())
                .build());
        AtomicLong readTime = new AtomicLong();
        doAnswer(invocation -> {
            long startTime = System.nanoTime();
            ByteBuffer message = invocation.getArgument(1);
            message.position(message.limit());
            IOSession session = invocation.getArgument(0);
            for (int i = 0; i < MESSAGES_PER_READ; i++) {
                session.send(new byte[8]);
            }
            readTime.addAndGet(System.nanoTime() - startTime);
            return null;
        }).when(serverIoEventsListener).onRead(any(), any(), anyLong());

        clientIOsession.send(new byte[8]);

        await().untilAsserted(() -> verify(serverIoEventsListener, times(MESSAGES_PER_READ)).onWrite(any(), any()));
        await().until(() -> longestReadTime.get() >= readTime.get());
        assertThat(totalWriteTime.get()).isLessThan(readTime.get() / 4);
    }

    private ClientBuilder sslClientBuilder() {
        return getTestClientBuilder().toBuilder()
                .SSLSettings(SSLSettings.builder().sslContext(getClientSSLContext()).build())
                .build();
    }

    private ServerBuilder sslServerBuilder() {
        return getTestServerBuilder().toBuilder()
                .serverSSLSettings(ServerSSLSettings.builder().sslContext(getServerSSLContext()).build())
                .build();
    }

    private void connect(ClientBuilder clientBuilder, ServerBuilder serverBuilder) {
        IOWorkersGroup measuredGroup = IOWorkersGroupSettings.builder()
                .id("load")
                .ioWorkerLoadBalancer(MinIOThreadLoadSessionLoadBalancer.getInstance())
                .ioWorkerStatisticsProvider(worker -> new LongestReadTime())
                .build()
                .newInstance();
        setupTestEnvAndWaitForConnections(clientBuilder, serverBuilder.toBuilder().ioWorkersGroup(measuredGroup).build());
        doAnswer(invocation -> {
            ByteBuffer message = invocation.getArgument(1);
            message.position(message.limit());
            Thread.sleep(READ_MILLIS);
            return null;
        }).when(serverIoEventsListener).onRead(any(), any(), anyLong());
    }

    private void assertReadTimeIsMeasured() {
        longestReadTime.set(0);
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            clientIOsession.send(new byte[512]);
            return longestReadTime.get() >= TimeUnit.MILLISECONDS.toNanos(READ_MILLIS);
        });
    }

    private final class LongestReadTime implements IOWorkerStats {

        @Override
        public Duration getStatsResolution() {
            return Duration.ofMillis(50);
        }

        @Override
        public void onReadCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
            longestReadTime.accumulateAndGet(cpuTimeTakenInNanos, Math::max);
        }

        @Override
        public void onWriteCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
            totalWriteTime.addAndGet(cpuTimeTakenInNanos);
        }
    }
}
