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
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.BusyPollSelectStrategy;
import org.lolaf.ringos.Deadline;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * The kernel has no queue to poll over loopback: this covers that nothing waits for the busy poll time, not the polling.
 */
class BusyPollSelectStrategyLoopbackTest extends AbstractTest {

    private static final Duration BUSY_POLL_TIME = Duration.ofSeconds(10);

    private static IOWorkersGroup busyPollingGroup(String id) {
        return IOWorkersGroupSettings.builder()
                .id(id)
                .clearIoThreadGroups()
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                        .selectStrategy(new BusyPollSelectStrategy(BUSY_POLL_TIME)).build())
                .build()
                .newInstance();
    }

    @Test
    void exchangesMessagesAndStopsWellWithinTheBusyPollTime() {
        long start = System.nanoTime();
        setupTestEnvAndWaitForConnections(
                getTestClientBuilder().toBuilder().ioWorkersGroup(busyPollingGroup("busy-poll-client")).build(),
                getTestServerBuilder().toBuilder().ioWorkersGroup(busyPollingGroup("busy-poll-server")).build());
        AtomicReference<byte[]> receivedByServer = trapReceivedMessage(serverIoEventsListener, serverClientIOsession);
        AtomicReference<byte[]> receivedByClient = trapReceivedMessage(clientIoEventsListener, clientIOsession);

        sendFromThisThread(clientIOsession, "request");
        verifyReceivedMessage(receivedByServer, "request");
        sendFromThisThread(serverClientIOsession, "response");
        verifyReceivedMessage(receivedByClient, "response");

        assertThatCode(() -> {
            client.stop(Deadline.immediate());
            server.stop(Deadline.immediate());
        }).doesNotThrowAnyException();
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(BUSY_POLL_TIME);
    }

    private static void sendFromThisThread(IOSession session, String message) {
        session.send(session.borrow(message.length()).put(message.getBytes()), true);
    }
}
