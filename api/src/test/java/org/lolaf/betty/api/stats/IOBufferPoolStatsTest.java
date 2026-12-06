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
package org.lolaf.betty.api.stats;

import org.junit.jupiter.api.Test;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.stats.IOBufferPoolStats.LoggingIOBufferPoolStats;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * The logging statistics name the session only in what they log, so whether they logged shows in whether they asked
 * the session for its id.
 */
class IOBufferPoolStatsTest {

    private static final int ZONE = 4096;

    private final IOSession session = mock(IOSession.class);

    @Test
    void collectEverySecondFromTheStartUnlessOverridden() {
        IOBufferPoolStats stats = new IOBufferPoolStats() {
        };

        assertThat(stats.getStatsResolution()).isEqualTo(Duration.ofSeconds(1));
        assertThat(stats.enabledByDefault()).isTrue();
    }

    @Test
    void ignoreWhatAnImplementationDoesNotOverride() {
        IOBufferPoolStats stats = new IOBufferPoolStats() {
        };

        stats.startStatsCollection(session, 1000);
        stats.onPooledBufferHits(session, ZONE, 3);
        stats.onStarvedPoolBufferMiss(session, ZONE, 2);
        stats.onOversizeBufferMiss(session, 1);
        stats.onFreeBufferCount(session, ZONE, 8, 5);
        stats.onHitRatio(session, 6, 0.5);
        stats.endStatsCollection(session);

        verifyNoInteractions(session);
    }

    @Test
    void theLoggingStatsSayNothingOfAPoolThatServesItsBorrows() {
        IOBufferPoolStats stats = new LoggingIOBufferPoolStats();

        stats.onOversizeBufferMiss(session, 0);
        stats.onStarvedPoolBufferMiss(session, ZONE, 0);
        stats.onHitRatio(session, 100, 0.95);

        verifyNoInteractions(session);
    }

    @Test
    void theLoggingStatsReportOversizedBorrows() {
        new LoggingIOBufferPoolStats().onOversizeBufferMiss(session, 2);

        verify(session).getId();
    }

    @Test
    void theLoggingStatsReportAStarvedZone() {
        new LoggingIOBufferPoolStats().onStarvedPoolBufferMiss(session, ZONE, 2);

        verify(session).getId();
    }

    @Test
    void theLoggingStatsReportAHitRatioUnderNineTenthsByDefault() {
        new LoggingIOBufferPoolStats().onHitRatio(session, 100, 0.85);

        verify(session).getId();
    }

    @Test
    void theLoggingStatsReportAHitRatioOnlyUnderTheTargetGiven() {
        IOBufferPoolStats stats = new LoggingIOBufferPoolStats(0.5);

        stats.onHitRatio(session, 100, 0.85);
        verifyNoInteractions(session);

        stats.onHitRatio(session, 100, 0.45);
        verify(session).getId();
    }
}
