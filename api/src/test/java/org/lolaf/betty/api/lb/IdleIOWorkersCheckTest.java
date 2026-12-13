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
import org.lolaf.betty.api.io.IOWorker;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.NetworkChannel;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@Isolated("a warning is missed while another class is still starting SLF4J")
class IdleIOWorkersCheckTest {

    private static final String FIRST_ADDRESS = "192.0.2.1";
    private static final String SECOND_ADDRESS = "198.51.100.1";

    private final TestLogger logger = TestLoggerFactory.getTestLogger(IdleIOWorkersCheck.class);
    private final Map<String, NetworkAdapter> adapters = new HashMap<>();
    private final IdleIOWorkersCheck check =
            new IdleIOWorkersCheck(address -> Optional.ofNullable(adapters.get(address.getHostAddress())));

    private static IOWorker[] workers(String group, int count) {
        return IntStream.range(0, count).mapToObj(i -> {
            IOWorker worker = mock(IOWorker.class);
            when(worker.getName()).thenReturn(group + "-" + i);
            return worker;
        }).toArray(IOWorker[]::new);
    }

    private static NetworkChannel channelOn(String localAddress) throws IOException {
        NetworkChannel channel = mock(NetworkChannel.class);
        when(channel.getLocalAddress()).thenReturn(new InetSocketAddress(InetAddress.getByName(localAddress), 9100));
        return channel;
    }

    @BeforeEach
    void setUp() {
        logger.clearAll();
        adapters.put(FIRST_ADDRESS, new NetworkAdapter("eth0", 2));
    }

    private List<String> warnings() {
        return logger.getAllLoggingEvents().stream().map(LoggingEvent::getFormattedMessage).collect(Collectors.toList());
    }

    @Test
    void warnsOncePerGroupWithMoreWorkersThanQueues() throws IOException {
        IOWorker[] clients = workers("clients", 4);
        check.onChannel(channelOn(FIRST_ADDRESS), clients);
        check.onChannel(channelOn(FIRST_ADDRESS), clients);

        assertThat(warnings()).singleElement().asString()
                .contains("clients-0", "4 IO threads", "eth0", "2 RX queue(s)");

        check.onChannel(channelOn(FIRST_ADDRESS), workers("servers", 3));
        assertThat(warnings()).hasSize(2);
    }

    @Test
    void acceptsAsManyWorkersAsQueuesOrFewer() throws IOException {
        check.onChannel(channelOn(FIRST_ADDRESS), workers("equal", 2));
        check.onChannel(channelOn(FIRST_ADDRESS), workers("fewer", 1));

        assertThat(warnings()).isEmpty();
    }

    @Test
    void addsUpTheQueuesOfSeveralAdaptersButCountsEachOnce() throws IOException {
        adapters.put(SECOND_ADDRESS, new NetworkAdapter("eth0", 2));
        adapters.put("203.0.113.1", new NetworkAdapter("eth1", 1));
        IOWorker[] workers = workers("two-adapters", 4);
        adapters.put(FIRST_ADDRESS, new NetworkAdapter("eth2", 4));

        check.onChannel(channelOn(FIRST_ADDRESS), workers);
        check.onChannel(channelOn(SECOND_ADDRESS), workers);
        check.onChannel(channelOn("203.0.113.1"), workers);

        assertThat(warnings()).isEmpty();

        IOWorker[] threeWorkers = workers("same-adapter-twice", 3);
        adapters.put(FIRST_ADDRESS, new NetworkAdapter("eth0", 2));
        check.onChannel(channelOn(FIRST_ADDRESS), threeWorkers);
        check.onChannel(channelOn(SECOND_ADDRESS), threeWorkers);

        assertThat(warnings()).singleElement().asString().contains("2 RX queue(s)");
    }

    @Test
    void saysNothingAboutAnAdapterItCannotRead() throws IOException {
        IOWorker[] workers = workers("unknown", 8);

        check.onChannel(channelOn(SECOND_ADDRESS), workers);
        check.onChannel(channelOn(FIRST_ADDRESS), workers);

        assertThat(warnings()).isEmpty();
    }

    @Test
    void ignoresAChannelWithoutALocalAddress() throws IOException {
        check.onChannel(mock(NetworkChannel.class), workers("unbound", 8));

        assertThat(warnings()).isEmpty();
    }

    @Test
    void warnsAboutAGroupThatHasTheIdOfAnother() throws IOException {
        check.onChannel(channelOn(FIRST_ADDRESS), workers("default", 2));
        assertThat(warnings()).isEmpty();

        check.onChannel(channelOn(FIRST_ADDRESS), workers("default", 4));

        assertThat(warnings()).singleElement().asString().contains("4 IO threads");
    }
}
