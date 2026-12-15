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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.lolaf.betty.api.ClientBuilder;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.ringos.Deadline;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class IOThreadContextTest {

    private static final int QUEUE_SIZE = 4;

    private final List<IOWorkerImpl> workers;
    private final List<SocketChannel> sockets;
    private final CountDownLatch releaseReceiver;
    private final TestLogger logger;
    private ServerSocketChannel listener;

    IOThreadContextTest() {
        this.workers = new ArrayList<>();
        this.sockets = new ArrayList<>();
        this.releaseReceiver = new CountDownLatch(1);
        this.logger = TestLoggerFactory.getTestLogger(IOThreadContext.class);
    }

    @BeforeEach
    void listen() throws IOException {
        logger.clearAll();
        listener = ServerSocketChannel.open().bind(new InetSocketAddress("localhost", 0));
    }

    @AfterEach
    void stopAll() throws IOException {
        releaseReceiver.countDown();
        workers.forEach(worker -> worker.stop(Deadline.immediate()));
        for (SocketChannel socket : sockets) {
            socket.close();
        }
        listener.close();
    }

    @Test
    void anIOThreadWaitingLongForAnotherOneIsWarnedOfOnce() throws Exception {
        IOSession sender = startSession("sender");
        IOSession receiver = startSession("wait-warning-receiver");
        String receiverThread = holdIOThread(receiver);
        AtomicReference<String> senderThread = new AtomicReference<>();
        CountDownLatch sent = new CountDownLatch(2);

        sender.processTask(() -> {
            senderThread.set(Thread.currentThread().getName());
            sendMessages(receiver, QUEUE_SIZE + 1);
            sent.countDown();
        });
        Thread applicationThread = new Thread(() -> {
            sendMessages(receiver, 1);
            sent.countDown();
        }, "application");
        applicationThread.start();

        await().atMost(Duration.ofSeconds(5)).until(() -> !warningsAbout(receiver).isEmpty());
        TimeUnit.SECONDS.sleep(1);
        releaseReceiver.countDown();

        assertThat(sent.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(warningsAbout(receiver)).singleElement().satisfies(warning -> {
            assertThat(warning.getThreadName()).isEqualTo(senderThread.get());
            assertThat(warning.getFormattedMessage()).contains(receiver.getId(), receiverThread, "forwarding-between-sessions");
        });
    }

    private List<LoggingEvent> warningsAbout(IOSession receiver) {
        return logger.getAllLoggingEvents().stream()
                .filter(event -> event.getFormattedMessage().contains(receiver.getId()))
                .collect(Collectors.toList());
    }

    private static void sendMessages(IOSession session, int count) {
        IntStream.range(0, count).forEach(i -> session.send(session.borrow(4).putInt(i), true));
    }

    private String holdIOThread(IOSession session) throws InterruptedException {
        CountDownLatch holding = new CountDownLatch(1);
        AtomicReference<String> ioThread = new AtomicReference<>();
        session.processTask(() -> {
            ioThread.set(Thread.currentThread().getName());
            holding.countDown();
            try {
                releaseReceiver.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(holding.await(10, TimeUnit.SECONDS)).isTrue();
        return ioThread.get();
    }

    private IOSession startSession(String id) throws IOException {
        IOWorkerImpl worker = new IOWorkerImpl(id, IOWorkersGroupSettings.builder().id(id).build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build()).start();
        workers.add(worker);
        SocketChannel socket = SocketChannel.open(listener.getLocalAddress());
        sockets.add(socket);
        sockets.add(listener.accept());
        worker.register(true, socket, ClientBuilder.builder().id(id)
                .ioSettings(IOSettings.builder().tasksRingBufferSize(QUEUE_SIZE).build())
                .ioEventsListener(new AbstractTest.TestIOEventsListener()).build());
        await().until(() -> worker.getRegisteredSessionsCount() == 1);
        return worker.getRegisteredSessions().get(0);
    }
}
