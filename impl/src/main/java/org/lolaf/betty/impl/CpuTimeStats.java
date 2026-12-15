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

import org.lolaf.betty.api.stats.IOStats;

/**
 * The CPU time an IO thread spends on a session, measured only while its worker collects statistics.
 */
interface CpuTimeStats {

    /**
     * @param ioStatsStartTime the start time the caller took from its {@link IOStats}, reused when the load is not measured
     */
    long startRead(long ioStatsStartTime);

    /**
     * @param ioStatsStartTime the start time the caller took from its {@link IOStats}, reused when the load is not measured
     */
    long startWrite(long ioStatsStartTime);

    long startTask(IOStats ioStats);

    void addRead(long startTime, IOStats ioStats);

    void addWrite(long startTime, IOStats ioStats);

    void addTask(long startTime, IOStats ioStats);
}
