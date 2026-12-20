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
import org.lolaf.betty.api.Client;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.ss.WakeupSelectStrategy;
import org.lolaf.ringos.Deadline;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The client's IO thread sleeps for a minute unless it is woken, so a send it misses fails the test instead of leaving
 * at the next timeout.
 */
class SendFromAnotherThreadTest extends AbstractTest {

    private static final int MESSAGE_SIZE = 8;

    private final WritableKeysCounter selectStrategy;
    private IOWorkersGroup clientIOWorkers;

    SendFromAnotherThreadTest() {
        this.selectStrategy = new WritableKeysCounter();
    }

    @Test
    void aSendDoesNotAskTheSelectorWhetherTheSocketIsWritable() {
        AtomicInteger received = connect(false);
        send(1);
        await().untilAtomic(received, equalTo(MESSAGE_SIZE));
        int writableKeysOnceConnected = selectStrategy.writableKeys.get();

        for (int sent = 2; sent <= 50; sent++) {
            send(1);
            await().pollInterval(Duration.ofMillis(1)).untilAtomic(received, equalTo(sent * MESSAGE_SIZE));
        }

        assertThat(selectStrategy.writableKeys).hasValue(writableKeysOnceConnected);
    }

    @Test
    void noSendOfConcurrentThreadsIsMissed() throws InterruptedException {
        int threadsCount = 4;
        int messagesPerThread = 50_000;
        AtomicInteger received = connect(false);

        List<Thread> senders = new ArrayList<>();
        for (int i = 0; i < threadsCount; i++) {
            Thread sender = new Thread(() -> send(messagesPerThread));
            senders.add(sender);
            sender.start();
        }
        for (Thread sender : senders) {
            sender.join();
        }

        await().untilAtomic(received, equalTo(threadsCount * messagesPerThread * MESSAGE_SIZE));
    }

    @Test
    void aMessageQueuedFromAWriteCallbackIsNotLeftBehind() {
        AtomicInteger received = connect(true);

        clientIOsession.send(message(), null, (message, error, context) -> send(1), true);

        await().untilAtomic(received, equalTo(2 * MESSAGE_SIZE));
    }

    @Test
    void aMessageQueuedFromOnDisconnectedOfAnotherSessionOfTheIOThreadIsNotLeftBehind() {
        AtomicInteger received = connect(true);
        IOEventsListener stoppedSessionListener = getIOEventsListenerMock();
        doAnswer(invocation -> {
            send(1);
            return null;
        }).when(stoppedSessionListener).onDisconnected(any());
        Client stoppedClient = getTestClientBuilder().toBuilder()
                .id("stopped")
                .ioEventsListener(stoppedSessionListener)
                .ioWorkersGroup(clientIOWorkers)
                .build().newInstance();
        stoppedClient.start();
        try {
            waitForConnection(stoppedSessionListener).stop(Deadline.immediate());

            // sooner than the client's reconnection, which wakes the IO thread
            await().atMost(Duration.ofMillis(500)).untilAtomic(received, equalTo(MESSAGE_SIZE));
        } finally {
            stoppedClient.stop(Deadline.immediate());
        }
    }

    @Test
    void aPausedSessionWritesNothingUntilItIsResumed() {
        AtomicInteger received = connect(false);
        clientIOsession.pause(Deadline.immediate());

        send(3);

        await().during(Duration.ofMillis(300)).untilAtomic(received, equalTo(0));
        clientIOsession.resume();
        await().untilAtomic(received, equalTo(3 * MESSAGE_SIZE));
    }

    @Test
    void workQueuedOnTheStoppedWorkerASessionLeftIsSignalledToItsNewWorker() {
        IOWorkerImpl stoppedWorker = new IOWorkerImpl("stopped", IOWorkersGroupSettings.builder().build(),
                IOWorkersGroupSettings.IOThreadGroup.builder().build());
        stoppedWorker.start();
        stoppedWorker.stop(Deadline.immediate());
        IOWorkerImpl newWorker = mock(IOWorkerImpl.class);
        IOSessionImpl movedSession = mock(IOSessionImpl.class);
        SessionQueue queue = new SessionQueue(movedSession, IOSettings.builder().build(), null, null);
        when(movedSession.getQueue()).thenReturn(queue);
        when(movedSession.getOwnerWorker()).thenReturn(stoppedWorker, newWorker);

        queue.signalIOThread();

        verify(newWorker).signalQueuedWork(any());
    }

    private AtomicInteger connect(boolean orderedWrites) {
        clientIOWorkers = IOWorkersGroupSettings.builder()
                .id("client-" + port)
                .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                        .name("client")
                        .ioThreadCount(1)
                        .selectStrategy(selectStrategy)
                        .build())
                .build().newInstance();
        setupTestEnvAndWaitForConnections(
                getTestClientBuilder().toBuilder()
                        .ioSettings(IOSettings.builder().orderedWrites(orderedWrites).multiThreadedWriteAPICalls(true).build())
                        .ioWorkersGroup(clientIOWorkers)
                        .build(),
                getTestServerBuilder());
        return trapReceivedBytesCount(serverIoEventsListener, serverClientIOsession);
    }

    private void send(int messagesCount) {
        for (int i = 0; i < messagesCount; i++) {
            clientIOsession.send(message(), true);
        }
    }

    private ByteBuffer message() {
        return clientIOsession.borrow(MESSAGE_SIZE).putLong(1L);
    }

    private static final class WritableKeysCounter extends WakeupSelectStrategy {

        private final AtomicInteger writableKeys;

        WritableKeysCounter() {
            super(60_000);
            this.writableKeys = new AtomicInteger();
        }

        @Override
        public int select(Selector selector, Consumer<SelectionKey> selectionKeyConsumer) throws IOException {
            return super.select(selector, key -> {
                if (key.isValid() && key.isWritable()) {
                    writableKeys.incrementAndGet();
                }
                selectionKeyConsumer.accept(key);
            });
        }
    }
}
