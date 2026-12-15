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

import lombok.AccessLevel;
import lombok.Getter;
import org.lolaf.betty.api.stats.IOStats;

@Getter
final class ActiveCpuTimeStats implements CpuTimeStats {

    private long readCpuTimeInNanos;
    private long tasksCpuTimeInNanos;
    private long writeCpuTimeInNanos;
    @Getter(AccessLevel.NONE)
    private boolean loadMeasured;

    /**
     * @param loadMeasured whether the worker measures its load: an {@link IOStats} that is off or does not time an
     *                     operation returns a constant, which would hide it, so the system clock is read instead
     */
    void reset(boolean loadMeasured) {
        this.loadMeasured = loadMeasured;
        readCpuTimeInNanos = tasksCpuTimeInNanos = writeCpuTimeInNanos = 0;
    }

    void transferTo(ActiveCpuTimeStats other) {
        other.readCpuTimeInNanos = readCpuTimeInNanos;
        other.tasksCpuTimeInNanos = tasksCpuTimeInNanos;
        other.writeCpuTimeInNanos = writeCpuTimeInNanos;
        readCpuTimeInNanos = tasksCpuTimeInNanos = writeCpuTimeInNanos = 0;
    }

    @Override
    public long startRead(long ioStatsStartTime) {
        return loadMeasured ? System.nanoTime() : ioStatsStartTime;
    }

    @Override
    public long startWrite(long ioStatsStartTime) {
        return loadMeasured ? System.nanoTime() : ioStatsStartTime;
    }

    @Override
    public long startTask(IOStats ioStats) {
        return now(ioStats, IOStats.Operation.IO_THREAD_TASK);
    }

    @Override
    public void addRead(long startTime, IOStats ioStats) {
        readCpuTimeInNanos += now(ioStats, IOStats.Operation.IO_SOCKET_READ) - startTime;
    }

    @Override
    public void addWrite(long startTime, IOStats ioStats) {
        writeCpuTimeInNanos += now(ioStats, IOStats.Operation.IO_SOCKET_WRITE) - startTime;
    }

    @Override
    public void addTask(long startTime, IOStats ioStats) {
        tasksCpuTimeInNanos += now(ioStats, IOStats.Operation.IO_THREAD_TASK) - startTime;
    }

    private long now(IOStats ioStats, IOStats.Operation operation) {
        return loadMeasured ? System.nanoTime() : ioStats.getTimeInNanos(operation);
    }
}
