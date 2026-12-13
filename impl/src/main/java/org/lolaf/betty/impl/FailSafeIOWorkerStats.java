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

import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.stats.IOWorkerStats;

import java.time.Duration;

/**
 * Wraps an application's {@link IOWorkerStats} so that a callback throwing logs instead of ending the periodic
 * collection, which also measures the load for the load balancer.
 */
@Slf4j
@AllArgsConstructor
class FailSafeIOWorkerStats implements IOWorkerStats {

    private final IOWorkerStats ioWorkerStats;

    @Override
    public Duration getStatsResolution() {
        return ioWorkerStats.getStatsResolution();
    }

    @Override
    public boolean enabledByDefault() {
        return ioWorkerStats.enabledByDefault();
    }

    @Override
    public void onStatsCollectionStart(IOWorker ioWorker, long statsTime) {
        try {
            ioWorkerStats.onStatsCollectionStart(ioWorker, statsTime);
        } catch (Exception ex) {
            log.error("Failed to call onStatsCollectionStart()", ex);
        }
    }

    @Override
    public void onStatsCollectionEnd(IOWorker ioWorker) {
        try {
            ioWorkerStats.onStatsCollectionEnd(ioWorker);
        } catch (Exception ex) {
            log.error("Failed to call onStatsCollectionEnd()", ex);
        }
    }

    @Override
    public void onReadCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
        try {
            ioWorkerStats.onReadCPUTimeTaken(ioWorker, ioSession, cpuTimeTakenInNanos);
        } catch (Exception ex) {
            log.error("Failed to call onReadCPUTimeTaken()", ex);
        }
    }

    @Override
    public void onTasksCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
        try {
            ioWorkerStats.onTasksCPUTimeTaken(ioWorker, ioSession, cpuTimeTakenInNanos);
        } catch (Exception ex) {
            log.error("Failed to call onTasksCPUTimeTaken()", ex);
        }
    }

    @Override
    public void onWriteCPUTimeTaken(IOWorker ioWorker, IOSession ioSession, long cpuTimeTakenInNanos) {
        try {
            ioWorkerStats.onWriteCPUTimeTaken(ioWorker, ioSession, cpuTimeTakenInNanos);
        } catch (Exception ex) {
            log.error("Failed to call onWriteCPUTimeTaken()", ex);
        }
    }

    @Override
    public void onConnectCPUTimeTaken(IOWorker ioWorker, long cpuTimeTakenInNanos) {
        try {
            ioWorkerStats.onConnectCPUTimeTaken(ioWorker, cpuTimeTakenInNanos);
        } catch (Exception ex) {
            log.error("Failed to call onConnectCPUTimeTaken()", ex);
        }
    }

    @Override
    public void onAcceptCPUTimeTaken(IOWorker ioWorker, long cpuTimeTakenInNanos) {
        try {
            ioWorkerStats.onAcceptCPUTimeTaken(ioWorker, cpuTimeTakenInNanos);
        } catch (Exception ex) {
            log.error("Failed to call onAcceptCPUTimeTaken()", ex);
        }
    }

    @Override
    public void onSelectedKeysCount(IOWorker ioWorker, int selectedKeysCount) {
        try {
            ioWorkerStats.onSelectedKeysCount(ioWorker, selectedKeysCount);
        } catch (Exception ex) {
            log.error("Failed to call onSelectedKeysCount()", ex);
        }
    }

    @Override
    public void onSessionWritesRingBufferFull(IOWorker ioWorker, IOSession ioSession) {
        try {
            ioWorkerStats.onSessionWritesRingBufferFull(ioWorker, ioSession);
        } catch (Exception ex) {
            log.error("Failed to call onSessionWritesRingBufferFull()", ex);
        }
    }

    @Override
    public void onSessionTasksRingBufferFull(IOWorker ioWorker, IOSession ioSession) {
        try {
            ioWorkerStats.onSessionTasksRingBufferFull(ioWorker, ioSession);
        } catch (Exception ex) {
            log.error("Failed to call onSessionTasksRingBufferFull()", ex);
        }
    }
}
