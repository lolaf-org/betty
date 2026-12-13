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
package org.lolaf.betty.api.lb;

import com.github.valfirst.slf4jtest.LoggingEvent;
import com.github.valfirst.slf4jtest.TestLogger;
import com.github.valfirst.slf4jtest.TestLoggerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.slf4j.event.Level;

import java.io.IOException;
import java.nio.channels.NetworkChannel;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Isolated("a warning is missed while another class is still starting SLF4J")
class NapIdLoadBalancerPinningTest {

    private final TestLogger logger = TestLoggerFactory.getTestLogger(RxQueueCpus.class);
    private final Map<Integer, Integer> cpuByNapiId = new HashMap<>();
    private final Map<IOWorker, List<IOSession>> sessions = new HashMap<>();
    private final AtomicInteger nextNapiId = new AtomicInteger(8193);
    private final NapIdLoadBalancer lb = new NapIdLoadBalancer(true, this::cpuOf, address -> Optional.empty());

    private OptionalInt cpuOf(int napiId) {
        Integer cpu = cpuByNapiId.get(napiId);
        return cpu == null ? OptionalInt.empty() : OptionalInt.of(cpu);
    }

    private IOWorker worker(String name) {
        IOWorker worker = mock(IOWorker.class, name);
        when(worker.getName()).thenReturn(name);
        when(worker.isStarted()).thenReturn(true);
        sessions.put(worker, new ArrayList<>());
        when(worker.getRegisteredSessions()).thenAnswer(call -> List.copyOf(sessions.get(worker)));
        return worker;
    }

    private static NetworkChannel channelOf(int napiId) throws IOException {
        NetworkChannel channel = mock(NetworkChannel.class);
        when(channel.getOption(any())).thenReturn(napiId);
        return channel;
    }

    private int queueServedBy(int cpu) {
        int napiId = nextNapiId.getAndIncrement();
        cpuByNapiId.put(napiId, cpu);
        return napiId;
    }

    private IOWorker connect(int napiId, IOWorker... workers) throws IOException {
        NetworkChannel channel = channelOf(napiId);
        IOSession session = mock(IOSession.class);
        when(session.getNetworkChannel()).thenReturn(channel);
        IOWorker worker = lb.selectIOWorker(channel, workers);
        sessions.get(worker).add(session);
        return worker;
    }

    private List<String> logged(Level level) {
        return logger.getAllLoggingEvents().stream().filter(event -> level.equals(event.getLevel()))
                .map(LoggingEvent::getFormattedMessage).collect(Collectors.toList());
    }

    private List<String> warnings() {
        return logged(Level.WARN);
    }

    @BeforeEach
    void clearLogs() {
        logger.clearAll();
    }

    @Test
    void onlyThePinningInstancePins() {
        assertThat(NapIdLoadBalancer.getInstance().pinsIOWorkers()).isFalse();
        assertThat(NapIdLoadBalancer.getPinningInstance().pinsIOWorkers()).isTrue();
        assertThat(NapIdLoadBalancer.getPinningInstance()).isSameAs(NapIdLoadBalancer.getPinningInstance());
    }

    @Test
    void givesEachWorkerTheCpuOfItsQueue() throws IOException {
        IOWorker[] workers = {worker("w0"), worker("w1"), worker("w2")};
        IOWorker first = connect(queueServedBy(4), workers);
        IOWorker second = connect(queueServedBy(7), workers);

        assertThat(lb.selectCpus(workers)).containsOnly(Map.entry(first, 4), Map.entry(second, 7));
        assertThat(warnings()).isEmpty();
    }

    @Test
    void followsAnInterruptThatMoves() throws IOException {
        IOWorker[] workers = {worker("w0"), worker("w1")};
        int napiId = queueServedBy(4);
        IOWorker worker = connect(napiId, workers);
        lb.selectCpus(workers);

        cpuByNapiId.put(napiId, 5);

        assertThat(lb.selectCpus(workers)).containsOnly(Map.entry(worker, 5));
    }

    @Test
    void saysOnceWhyAWorkerIsPinnedMovedAndUnpinned() throws IOException {
        IOWorker worker = worker("w0");
        IOWorker[] workers = {worker};
        int napiId = queueServedBy(4);
        connect(napiId, worker);

        lb.selectCpus(workers);
        lb.selectCpus(workers);
        assertThat(logged(Level.INFO)).singleElement().asString()
                .contains("Pinning w0 to CPU 4", "NAPI ID [" + napiId + "]");

        logger.clearAll();
        cpuByNapiId.put(napiId, 5);
        lb.selectCpus(workers);
        lb.selectCpus(workers);
        assertThat(logged(Level.INFO)).singleElement().asString().contains("Moving w0 from CPU 4 to CPU 5");

        logger.clearAll();
        sessions.get(worker).clear();
        lb.selectCpus(workers);
        lb.selectCpus(workers);
        assertThat(logged(Level.INFO)).singleElement().asString().contains("Unpinning w0 from CPU 5");
    }

    @Test
    void neverGivesOneCpuToTwoWorkersOfAGroup() throws IOException {
        IOWorker[] workers = {worker("w0"), worker("w1"), worker("w2")};
        connect(queueServedBy(4), workers);
        connect(queueServedBy(4), workers);
        IOWorker alone = connect(queueServedBy(6), workers);

        assertThat(lb.selectCpus(workers)).containsOnly(Map.entry(alone, 6));
        assertThat(lb.selectCpus(workers)).containsOnly(Map.entry(alone, 6));
        assertThat(warnings()).singleElement().asString().contains("CPU 4");
    }

    @Test
    void neverGivesOneCpuToTwoGroupsUntilTheFirstStops() throws IOException {
        IOWorker server = worker("server");
        IOWorker client = worker("client");
        int napiId = queueServedBy(4);
        connect(napiId, server);
        connect(napiId, client);

        assertThat(lb.selectCpus(new IOWorker[]{server})).containsOnly(Map.entry(server, 4));
        assertThat(lb.selectCpus(new IOWorker[]{client})).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("client", "server");

        when(server.isStarted()).thenReturn(false);
        assertThat(lb.selectCpus(new IOWorker[]{client})).containsOnly(Map.entry(client, 4));
    }

    @Test
    void leavesAWorkerServingQueuesOfSeveralCpusUnpinned() throws IOException {
        IOWorker worker = worker("w0");
        connect(queueServedBy(4), worker);
        connect(queueServedBy(5), worker);

        assertThat(lb.selectCpus(new IOWorker[]{worker})).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("w0", "[4, 5]");
    }

    @Test
    void ignoresTheLostQueueOfASilentSession() throws IOException {
        IOWorker worker = worker("w0");
        int lostNapiId = nextNapiId.getAndIncrement();
        connect(lostNapiId, worker);
        connect(queueServedBy(4), worker);

        assertThat(lb.selectCpus(new IOWorker[]{worker})).containsOnly(Map.entry(worker, 4));
        assertThat(warnings()).isEmpty();
    }

    @Test
    void pinsEveryWorkerOfTwoGroupsOnDifferentNetworkCards() throws IOException {
        IOWorker[] first = {worker("first-0"), worker("first-1")};
        IOWorker[] second = {worker("second-0"), worker("second-1")};

        for (int queue = 0; queue < 2; queue++) {
            connect(queueServedBy(queue), first);
            connect(queueServedBy(2 + queue), second);
        }

        assertThat(lb.selectCpus(first)).containsOnlyKeys(first);
        assertThat(lb.selectCpus(second)).containsOnlyKeys(second);
    }

    @Test
    void leavesAWorkerUnpinnedWhenTheCpuCannotBeFound() throws IOException {
        IOWorker worker = worker("w0");
        connect(nextNapiId.getAndIncrement(), worker);

        assertThat(lb.selectCpus(new IOWorker[]{worker})).isEmpty();
        assertThat(warnings()).singleElement().asString().contains("cannot be found");
    }
}
