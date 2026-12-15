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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.lolaf.betty.api.io.IOBufferPool;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWriter;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.ringos.Deadline;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;

/**
 * Every {@code send} of {@link IOWriter}, called on the IO thread: written at once, queued, or refused.
 */
class SendFromIOThreadTest extends AbstractTest {

    private static final int MESSAGE_SIZE = 8;
    private static final int QUEUE_SIZE = 4;

    private final AtomicInteger sent;
    private final AtomicInteger failed;
    private final List<Boolean> watermarkEvents;
    private final List<String> failedMessages;

    SendFromIOThreadTest() {
        this.sent = new AtomicInteger();
        this.failed = new AtomicInteger();
        this.watermarkEvents = new ArrayList<>();
        this.failedMessages = new CopyOnWriteArrayList<>();
    }

    @ParameterizedTest
    @EnumSource
    void aMessageIsWrittenBeforeSendReturns(Send send) throws Exception {
        AtomicInteger received = connect(false);

        runOnIOThread(() -> {
            send.message(this);
            assertThat(sent).hasValue(1);
        });

        await().untilAtomic(received, equalTo(MESSAGE_SIZE));
        assertThat(failed).hasValue(0);
    }

    @ParameterizedTest
    @EnumSource
    void aMessageIsQueuedWhenWritesAreOrdered(Send send) throws Exception {
        AtomicInteger received = connect(true);

        runOnIOThread(() -> {
            send.message(this);
            assertThat(sent).as("not written yet").hasValue(0);
        });

        await().untilAtomic(received, equalTo(MESSAGE_SIZE));
        await().untilAtomic(sent, equalTo(1));
        assertThat(failed).hasValue(0);
    }

    @ParameterizedTest
    @EnumSource
    void aMessageRefusedByAFullQueueFailsAndLeavesTheWatermark(Send send) throws Exception {
        AtomicInteger received = connect(false);
        clientIOsession.pause(Deadline.immediate());

        runOnIOThread(() -> {
            for (int i = 0; i < QUEUE_SIZE; i++) {
                send.message(this);
            }
            assertThat(failed).hasValue(0);
            assertThat(watermarkEvents).isEmpty();

            send.message(this);

            assertThat(failed).hasValue(1);
            assertThat(watermarkEvents).as("the refused message raised the watermark, then left it").containsExactly(true, false);
        });

        clientIOsession.resume();
        await().untilAtomic(received, equalTo(QUEUE_SIZE * MESSAGE_SIZE));
        await().untilAtomic(sent, equalTo(QUEUE_SIZE));
        assertThat(failed).hasValue(1);
    }

    @ParameterizedTest
    @EnumSource
    void aMessageRefusedByAFullQueueGivesItsBufferBackToThePool(Send send) throws Exception {
        connect(false);
        IOBufferPool pool = ((IOSessionImpl) clientIOsession).getIoBufferPool();
        AtomicInteger freeBuffers = new AtomicInteger();
        clientIOsession.pause(Deadline.immediate());

        runOnIOThread(() -> {
            freeBuffers.set(pool.getFreeBufferCount());
            for (int i = 0; i <= QUEUE_SIZE; i++) {
                send.message(this);
            }
        });
        clientIOsession.resume();
        await().untilAtomic(sent, equalTo(QUEUE_SIZE));

        runOnIOThread(() -> assertThat(pool.getFreeBufferCount()).isEqualTo(freeBuffers.get()));
    }

    @ParameterizedTest
    @EnumSource(names = {"BUFFER", "CALLBACK"})
    void aMessageRefusedByAFullQueueIsGivenBackFlipped(Send send) throws Exception {
        connect(false);
        clientIOsession.pause(Deadline.immediate());

        runOnIOThread(() -> {
            for (int i = 0; i <= QUEUE_SIZE; i++) {
                send.message(this);
            }
        });

        assertThat(failedMessages).containsExactly(flipped());
    }

    @Test
    void messagesAbandonedByAStopAreGivenBackFlipped() {
        int size = 16 * 1024 * 1024;
        connect(false);
        serverClientIOsession.pause(Deadline.immediate());

        for (int i = 0; i < 3; i++) {
            clientIOsession.send(ByteBuffer.allocate(size).position(size), null,
                    (message, error, context) -> onFailedMessage(message), false);
        }
        clientIOsession.stop(Deadline.immediate()).toCompletableFuture().join();

        assertThat(failedMessages).as("not one of them has gone out whole").hasSize(3)
                .allMatch(state -> state.endsWith("limit " + size))
                .contains("position 0, limit " + size);
    }

    private static String flipped() {
        return "position 0, limit " + MESSAGE_SIZE;
    }

    private void onFailedMessage(ByteBuffer message) {
        failedMessages.add("position " + message.position() + ", limit " + message.limit());
    }

    private AtomicInteger connect(boolean orderedWrites) {
        int queuedBytes = QUEUE_SIZE * MESSAGE_SIZE;
        setupTestEnvAndWaitForConnections(getTestClientBuilder().toBuilder()
                .ioEventsListener(new RecordingListener())
                .ioSettings(IOSettings.builder().orderedWrites(orderedWrites).tasksRingBufferSize(QUEUE_SIZE)
                        .writeLowWatermark(queuedBytes).writeHighWatermark(queuedBytes + 1).build())
                .build(), getTestServerBuilder());
        return trapReceivedBytesCount(serverIoEventsListener, serverClientIOsession);
    }

    private void runOnIOThread(Runnable task) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        List<Throwable> failures = new ArrayList<>();
        clientIOsession.processTask(() -> {
            try {
                task.run();
            } catch (Throwable e) {
                failures.add(e);
            } finally {
                done.countDown();
            }
        });
        assertThat(done.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(failures).isEmpty();
    }

    private void onAnswer(Throwable error) {
        (error == null ? sent : failed).incrementAndGet();
    }

    private enum Send {
        BUFFER {
            @Override
            void message(SendFromIOThreadTest test) {
                test.clientIOsession.send(test.newMessage(), true);
            }
        },
        CALLBACK {
            @Override
            void message(SendFromIOThreadTest test) {
                test.clientIOsession.send(test.newMessage(), null, (message, error, context) -> {
                    if (error != null) {
                        test.onFailedMessage(message);
                    }
                    test.onAnswer(error);
                }, true);
            }
        },
        FUTURE {
            @Override
            void message(SendFromIOThreadTest test) {
                test.clientIOsession.send(test.newMessage(), null, true).whenComplete((context, error) -> test.onAnswer(error));
            }
        },
        BUILDER {
            @Override
            void message(SendFromIOThreadTest test) {
                test.clientIOsession.send(new IOWriter.ByteBufferBuilder() {
                    @Override
                    public ByteBuffer build() {
                        return test.newMessage();
                    }

                    @Override
                    public boolean isPooledByteBuffer() {
                        return true;
                    }

                    @Override
                    public int getEstimatedByteBufferSize() {
                        return MESSAGE_SIZE;
                    }
                }, null, (message, error, context) -> test.onAnswer(error));
            }
        };

        abstract void message(SendFromIOThreadTest test);
    }

    private ByteBuffer newMessage() {
        return clientIOsession.borrow(MESSAGE_SIZE).putLong(1);
    }

    private final class RecordingListener extends TestIOEventsListener {

        @Override
        public void onWrite(IOSession session, ByteBuffer message) {
            onAnswer(null);
        }

        @Override
        public void onWriteFailure(IOSession session, ByteBuffer message) {
            onFailedMessage(message);
            onAnswer(new IllegalStateException("refused"));
        }

        @Override
        public void onWatermarkEvent(IOSession session, boolean highWatermarkReached, long bytesLeftToWrite) {
            watermarkEvents.add(highWatermarkReached);
        }
    }
}
