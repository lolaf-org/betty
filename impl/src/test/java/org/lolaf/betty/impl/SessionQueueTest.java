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
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.ringos.idling.RetryStrategy;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class SessionQueueTest {

    @Test
    void aThreadStartingToWaitLeavesTheBackoffOfAnotherAsItWas() throws Exception {
        SessionQueue queue = new SessionQueue(mock(IOSessionImpl.class), IOSettings.builder().build(), null, null);
        RetryStrategy retryStrategy = queue.getWritesRetryStrategy();
        retryStrategy.reset();
        for (int i = 0; i < 20; i++) {
            retryStrategy.awaitRetry();
        }
        Thread otherSender = new Thread(retryStrategy::reset);
        otherSender.start();
        otherSender.join();

        long start = System.nanoTime();
        for (int i = 0; i < 5; i++) {
            retryStrategy.awaitRetry();
        }

        assertThat(System.nanoTime() - start).as("still parking").isGreaterThan(TimeUnit.MILLISECONDS.toNanos(1));
    }
}
