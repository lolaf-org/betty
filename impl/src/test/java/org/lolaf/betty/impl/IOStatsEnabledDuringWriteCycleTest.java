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
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.stats.IOStats;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;

class IOStatsEnabledDuringWriteCycleTest extends AbstractTest {

    private static final int QUEUED_MESSAGES = 5;

    private final AtomicInteger sent;
    private final List<Long> socketWriteStartTimes;

    IOStatsEnabledDuringWriteCycleTest() {
        this.sent = new AtomicInteger();
        this.socketWriteStartTimes = new CopyOnWriteArrayList<>();
    }

    @Test
    void noSocketWriteIsReportedWithTheStartTimeOfTheDisabledStats() {
        setupTestEnvAndWaitForConnections(getTestClientBuilder().toBuilder()
                .ioStatsProvider(session -> new RecordingStats())
                .ioSettings(IOSettings.builder().orderedWrites(true).build())
                .build(), getTestServerBuilder());

        clientIOsession.processTask(() -> {
            send(() -> ((IOSessionImpl) clientIOsession).toggleIoStats(true));
            for (int i = 1; i < QUEUED_MESSAGES; i++) {
                send(() -> {
                });
            }
        });
        await().untilAtomic(sent, equalTo(QUEUED_MESSAGES));
        send(() -> {
        });
        await().untilAtomic(sent, equalTo(QUEUED_MESSAGES + 1));

        assertThat(socketWriteStartTimes).isNotEmpty().doesNotContain(0L);
    }

    private void send(Runnable onSent) {
        clientIOsession.send(clientIOsession.borrow(Long.BYTES).putLong(1), null, (message, error, context) -> {
            onSent.run();
            sent.incrementAndGet();
        }, true);
    }

    private final class RecordingStats implements IOStats {

        @Override
        public boolean enabledByDefault() {
            return false;
        }

        @Override
        public long getTimeInNanos(Operation operation) {
            return System.nanoTime();
        }

        @Override
        public void onSocketWrite(IOSession ioSession, int writtenBytes, long localWriteStartTimeInNanos) {
            socketWriteStartTimes.add(localWriteStartTimeInNanos);
        }
    }
}
