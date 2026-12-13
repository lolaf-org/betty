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
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkerLoadBalancer;
import org.lolaf.betty.api.io.IOWorkersGroup;
import org.lolaf.betty.api.lb.MinIOThreadLoadSessionLoadBalancer;
import org.lolaf.betty.api.lb.MinRegisteredSessionLoadBalancer;
import org.lolaf.betty.api.settings.IOWorkersGroupSettings;
import org.lolaf.betty.api.stats.IOWorkerStats;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.greaterThan;

class IOWorkerStatsTest extends AbstractTest {

    private static final Duration RESOLUTION = Duration.ofMillis(50);

    private final AtomicInteger collections;
    private IOWorkersGroup serverGroup;

    IOWorkerStatsTest() {
        this.collections = new AtomicInteger();
    }

    @Test
    void statisticsAreCollectedPeriodically() {
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);

        await().untilAtomic(collections, greaterThan(5));
    }

    @Test
    void statisticsStopWhenDisabledAndGoOnWhenEnabledAgain() {
        connectWith(MinRegisteredSessionLoadBalancer.getInstance(), true);
        await().untilAtomic(collections, greaterThan(2));

        server.enableIOWorkerStats(false);
        assertNoMoreCollections();

        server.enableIOWorkerStats(true);
        int collectionsBefore = collections.get();
        await().untilAsserted(() -> assertThat(collections.get()).isGreaterThan(collectionsBefore + 2));
    }

    @Test
    void disablingStatisticsKeepsMeasuringTheLoadForTheBalancer() {
        connectWith(MinIOThreadLoadSessionLoadBalancer.getInstance(), true);
        await().untilAtomic(collections, greaterThan(2));

        server.enableIOWorkerStats(false);
        assertNoMoreCollections();

        IOWorker worker = serverGroup.getIOWorkers().get(0);
        double loadWhenDisabled = worker.getLoad();
        await().until(() -> {
            clientIOsession.send(new byte[512]);
            return worker.getLoad() != loadWhenDisabled;
        });

        server.enableIOWorkerStats(true);
        int collectionsBefore = collections.get();
        await().untilAsserted(() -> assertThat(collections.get()).isGreaterThan(collectionsBefore + 2));
    }

    @Test
    void measuringTheLoadDoesNotCallStatisticsThatAreOffByDefault() {
        connectWith(MinIOThreadLoadSessionLoadBalancer.getInstance(), false);

        assertNoMoreCollections();
        assertThat(collections).hasValue(0);
    }

    private void assertNoMoreCollections() {
        await().pollDelay(RESOLUTION).until(() -> true);
        int collectionsBefore = collections.get();
        await().pollDelay(RESOLUTION.multipliedBy(6)).until(() -> true);
        assertThat(collections).hasValue(collectionsBefore);
    }

    private void connectWith(IOWorkerLoadBalancer loadBalancer, boolean enabledByDefault) {
        serverGroup = IOWorkersGroupSettings.builder()
                .id("stats-" + port)
                .ioWorkerLoadBalancer(loadBalancer)
                .workersLoadEMATimeWindow(Duration.ofMillis(500))
                .ioWorkerStatisticsProvider(worker -> new CountingStats(enabledByDefault))
                .build()
                .newInstance();
        setupTestEnvAndWaitForConnections(getTestClientBuilder(), getTestServerBuilder().toBuilder()
                .ioWorkersGroup(serverGroup)
                .build());
    }

    private final class CountingStats implements IOWorkerStats {

        private final boolean enabledByDefault;

        private CountingStats(boolean enabledByDefault) {
            this.enabledByDefault = enabledByDefault;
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
        public void onStatsCollectionStart(IOWorker ioWorker, long statsTime) {
            collections.incrementAndGet();
        }
    }
}
