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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.settings.IOBufferPoolSettings;
import org.lolaf.betty.api.stats.IOBufferPoolStats;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.DoubleAdder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.awaitility.Awaitility.await;

/**
 * A pool of two zones, two buffers each. The counts are summed over the collections, as the borrows of one test may
 * fall on either side of a collection.
 */
class IOBufferPoolStatsCollectionTest {

    private static final int SMALL = 1024;
    private static final int LARGE = 4096;
    private static final Duration RESOLUTION = Duration.ofMillis(20);
    private static final Duration SEVERAL_COLLECTIONS = RESOLUTION.multipliedBy(10);

    private IOBufferPoolImpl pool;

    @AfterEach
    void stopThePool() {
        pool.stop();
    }

    private IOBufferPoolImpl poolReportingTo(IOBufferPoolStats stats) {
        pool = new IOBufferPoolImpl(IOBufferPoolSettings.builder()
                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().bufferSize(SMALL).poolSize(2).build())
                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().bufferSize(LARGE).poolSize(2).build())
                .ioBufferPoolStatsProvider((ioSession, ioBufferPool) -> stats)
                .build()).start(null);
        return pool;
    }

    @Test
    void reportsEachZonesHitsAndMissesAndThePoolsHitRatio() {
        RecordedStats recorded = new RecordedStats(true);
        poolReportingTo(recorded);

        pool.borrowByteBuffer(SMALL);
        pool.borrowByteBuffer(SMALL);
        pool.borrowByteBuffer(SMALL);
        pool.borrowByteBuffer(SMALL + 1);
        pool.borrowByteBuffer(LARGE + 1);

        await().untilAsserted(() -> {
            assertThat(recorded.hits).containsEntry(SMALL, 2).containsEntry(LARGE, 1);
            assertThat(recorded.starved).containsEntry(SMALL, 1).containsEntry(LARGE, 0);
            assertThat(recorded.oversized).hasValue(1);
            assertThat(recorded.requests).hasValue(5);
            assertThat(recorded.requestsHit.sum()).isCloseTo(3, within(0.001));
            assertThat(recorded.free).containsEntry(SMALL, "0 of 2").containsEntry(LARGE, "1 of 2");
        });
        assertThat(recorded.collectionsEnded.get()).isEqualTo(recorded.collectionsStarted.get());
    }

    @Test
    void reportsNoHitRatioForAPeriodWithoutABorrow() {
        RecordedStats recorded = new RecordedStats(true);
        poolReportingTo(recorded);

        await().until(() -> recorded.collectionsEnded.get() >= 3);

        assertThat(recorded.hitRatiosReported).hasValue(0);
    }

    @Test
    void aBorrowGoesToTheSmallestZoneThatFitsAndBackToTheSameOne() {
        poolReportingTo(null);

        ByteBuffer small = pool.borrowByteBuffer(SMALL);
        ByteBuffer large = pool.borrowByteBuffer(SMALL + 1);

        assertThat(small.capacity()).isEqualTo(SMALL);
        assertThat(large.capacity()).isEqualTo(LARGE);
        assertThat(pool.getFreeBufferCount()).isEqualTo(2);

        pool.returnByteBuffer(large);
        pool.returnByteBuffer(small);
        pool.returnByteBuffer(ByteBuffer.allocate(SMALL / 2));

        assertThat(pool.getFreeBufferCount()).isEqualTo(4);
    }

    @Test
    void collectsNothingUntilEnabledWhenNotEnabledByDefault() {
        RecordedStats recorded = new RecordedStats(false);
        poolReportingTo(recorded);
        pool.borrowByteBuffer(SMALL);

        await().during(SEVERAL_COLLECTIONS).until(() -> recorded.collectionsStarted.get() == 0);

        pool.toggleIOBufferPoolStats(true);

        await().untilAsserted(() -> assertThat(recorded.hits).containsEntry(SMALL, 1));
    }

    @Test
    void stopsCollectingOnceDisabled() {
        RecordedStats recorded = new RecordedStats(true);
        poolReportingTo(recorded);
        await().until(() -> recorded.collectionsEnded.get() > 0);

        pool.toggleIOBufferPoolStats(false);
        pool.borrowByteBuffer(SMALL);

        await().during(SEVERAL_COLLECTIONS).until(() -> recorded.hits.getOrDefault(SMALL, 0) == 0);
    }

    @Test
    void aPoolWithoutStatsIgnoresBeingEnabled() {
        poolReportingTo(null);

        pool.toggleIOBufferPoolStats(true);
        pool.borrowByteBuffer(SMALL);

        assertThat(pool.getFreeBufferCount()).isEqualTo(3);
    }

    private static final class RecordedStats implements IOBufferPoolStats {

        private final boolean enabledByDefault;
        private final Map<Integer, Integer> hits;
        private final Map<Integer, Integer> starved;
        private final Map<Integer, String> free;
        private final AtomicInteger oversized;
        private final AtomicInteger requests;
        private final DoubleAdder requestsHit;
        private final AtomicInteger hitRatiosReported;
        private final AtomicInteger collectionsStarted;
        private final AtomicInteger collectionsEnded;

        private RecordedStats(boolean enabledByDefault) {
            this.enabledByDefault = enabledByDefault;
            this.hits = new ConcurrentHashMap<>();
            this.starved = new ConcurrentHashMap<>();
            this.free = new ConcurrentHashMap<>();
            this.oversized = new AtomicInteger();
            this.requests = new AtomicInteger();
            this.requestsHit = new DoubleAdder();
            this.hitRatiosReported = new AtomicInteger();
            this.collectionsStarted = new AtomicInteger();
            this.collectionsEnded = new AtomicInteger();
        }

        @Override
        public Duration getStatsResolution() {
            return RESOLUTION;
        }

        @Override
        public boolean enabledByDefault() {
            return enabledByDefault;
        }

        @Override
        public void startStatsCollection(IOSession ioSession, long statsTime) {
            collectionsStarted.incrementAndGet();
        }

        @Override
        public void endStatsCollection(IOSession ioSession) {
            collectionsEnded.incrementAndGet();
        }

        @Override
        public void onOversizeBufferMiss(IOSession ioSession, int missCount) {
            oversized.addAndGet(missCount);
        }

        @Override
        public void onStarvedPoolBufferMiss(IOSession ioSession, int bufferSizeZone, int missCount) {
            starved.merge(bufferSizeZone, missCount, Integer::sum);
        }

        @Override
        public void onFreeBufferCount(IOSession ioSession, int bufferSizeZone, int buffersCount, int freeBuffersCount) {
            free.put(bufferSizeZone, freeBuffersCount + " of " + buffersCount);
        }

        @Override
        public void onPooledBufferHits(IOSession ioSession, int bufferSizeZone, int hitCounts) {
            hits.merge(bufferSizeZone, hitCounts, Integer::sum);
        }

        @Override
        public void onHitRatio(IOSession ioSession, int totalRequests, double hitsRatio) {
            hitRatiosReported.incrementAndGet();
            requests.addAndGet(totalRequests);
            requestsHit.add(hitsRatio * totalRequests);
        }
    }
}
