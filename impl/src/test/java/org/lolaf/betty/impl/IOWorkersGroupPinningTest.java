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

import com.github.valfirst.slf4jtest.LoggingEvent;
import com.github.valfirst.slf4jtest.TestLogger;
import com.github.valfirst.slf4jtest.TestLoggerFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.parallel.Isolated;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkerLoadBalancer;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.WakeupSelectStrategy;
import org.lolaf.ringos.clib.CLibraryApi;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.Socket;
import java.nio.channels.NetworkChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.time.Duration;
import java.util.BitSet;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

@EnabledOnOs(OS.LINUX)
@Isolated("a warning is missed while another class is still starting SLF4J")
class IOWorkersGroupPinningTest extends AbstractTest {

    private static final Duration REBALANCE_INTERVAL = Duration.ofMillis(20);

    private final PinningLoadBalancer loadBalancer = new PinningLoadBalancer();
    private final AffinityRecorder affinity = new AffinityRecorder();

    private IOWorkersGroup startServer(Duration rebalanceInterval) {
        IOWorkersGroup group = IOWorkersGroupSettings.builder()
                .id("pinning")
                .ioWorkerLoadBalancer(loadBalancer)
                .ioWorkersRebalanceInterval(rebalanceInterval)
                .clearIoThreadGroups()
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().ioThreadCount(1).selectStrategy(affinity).build())
                .build()
                .newInstance();
        server = getTestServerBuilder().toBuilder().ioWorkersGroup(group).build().newInstance().start();
        return group;
    }

    @Test
    void pinsTheOnlyIOThreadThenGivesItsCpusBack() throws IOException {
        BitSet cpusOfTestThread = CLibraryApi.get().getThreadAffinity();
        int cpu = cpusOfTestThread.length() - 1;
        BitSet onlyThatCpu = new BitSet();
        onlyThatCpu.set(cpu);
        startServer(REBALANCE_INTERVAL);

        try (Socket ignored = new Socket("localhost", port)) {
            await().until(() -> affinity.cpus, cpusOfTestThread::equals);

            loadBalancer.cpu = cpu;
            await().until(() -> affinity.cpus, onlyThatCpu::equals);

            loadBalancer.cpu = null;
            await().until(() -> affinity.cpus, cpusOfTestThread::equals);
        }
        assertThat(CLibraryApi.get().getThreadAffinity()).isEqualTo(cpusOfTestThread);
    }

    @Test
    void givesTheCpusBackOnceTheLastSessionIsClosed() throws IOException {
        BitSet cpusOfTestThread = CLibraryApi.get().getThreadAffinity();
        loadBalancer.cpu = cpusOfTestThread.length() - 1;
        IOWorkersGroup group = startServer(REBALANCE_INTERVAL);

        try (Socket ignored = new Socket("localhost", port)) {
            await().until(() -> affinity.cpus != null && affinity.cpus.cardinality() == 1);
        }
        await().until(() -> group.getIOWorkers().get(0).getRegisteredSessionsCount() == 0);
        loadBalancer.cpu = null;

        await().until(() -> affinity.cpus, cpusOfTestThread::equals);
    }

    @Test
    void asksAgainForARefusedCpuUntilItIsGiven() throws IOException {
        loadBalancer.cpu = 1;
        try (MockedConstruction<IOThreadPinning> pinnings = mockConstruction(IOThreadPinning.class,
                (pinning, context) -> when(pinning.pinTo(1)).thenReturn(null, null, 1))) {
            startServer(REBALANCE_INTERVAL);

            try (Socket ignored = new Socket("localhost", port)) {
                IOThreadPinning pinning = pinnings.constructed().get(0);
                verify(pinning, timeout(10_000).times(3)).pinTo(1);
                verify(pinning, Mockito.after(10 * REBALANCE_INTERVAL.toMillis()).times(3)).pinTo(1);
            }
        }
    }

    @Test
    void asksAgainToLeaveACpuUntilItDoes() throws IOException {
        loadBalancer.cpu = 1;
        try (MockedConstruction<IOThreadPinning> pinnings = mockConstruction(IOThreadPinning.class, (pinning, context) -> {
            when(pinning.pinTo(1)).thenReturn(1);
            when(pinning.pinTo(null)).thenReturn(1, 1, null);
        })) {
            startServer(REBALANCE_INTERVAL);

            try (Socket ignored = new Socket("localhost", port)) {
                IOThreadPinning pinning = pinnings.constructed().get(0);
                verify(pinning, timeout(10_000)).pinTo(1);

                loadBalancer.cpu = null;

                verify(pinning, timeout(10_000).times(3)).pinTo(null);
                verify(pinning, Mockito.after(10 * REBALANCE_INTERVAL.toMillis()).times(3)).pinTo(null);
            }
        }
    }

    @Test
    void warnsThatItCannotPinWithoutARebalanceInterval() {
        TestLogger logger = TestLoggerFactory.getTestLogger(IOWorkersGroupImpl.class);

        startServer(null);

        Stream<String> messages = logger.getAllLoggingEvents().stream().map(LoggingEvent::getFormattedMessage);
        assertThat(messages).filteredOn(message -> message.contains("ioWorkersRebalanceInterval")).singleElement()
                .asString().contains("'pinning'");
    }

    private static class PinningLoadBalancer implements IOWorkerLoadBalancer {

        private volatile Integer cpu;

        @Override
        public IOWorker selectIOWorker(NetworkChannel networkChannel, IOWorker[] ioWorkers) {
            return ioWorkers[0];
        }

        @Override
        public boolean pinsIOWorkers() {
            return true;
        }

        @Override
        public Map<IOWorker, Integer> selectCpus(IOWorker[] ioWorkers) {
            Integer requestedCpu = cpu;
            return requestedCpu == null ? Map.of() : Map.of(ioWorkers[0], requestedCpu);
        }
    }

    private static class AffinityRecorder extends WakeupSelectStrategy {

        private volatile BitSet cpus;

        private AffinityRecorder() {
            super(10);
        }

        @Override
        public int select(Selector selector, Consumer<SelectionKey> selectionKeyConsumer) throws IOException {
            cpus = CLibraryApi.get().getThreadAffinity();
            return super.select(selector, selectionKeyConsumer);
        }
    }
}
