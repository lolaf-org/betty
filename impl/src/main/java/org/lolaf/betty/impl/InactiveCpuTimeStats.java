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
import lombok.NoArgsConstructor;
import org.lolaf.betty.api.stats.IOStats;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class InactiveCpuTimeStats implements CpuTimeStats {

    static final InactiveCpuTimeStats INSTANCE = new InactiveCpuTimeStats();

    @Override
    public long startRead(long ioStatsStartTime) {
        return 0;
    }

    @Override
    public long startWrite(long ioStatsStartTime) {
        return 0;
    }

    @Override
    public long startTask(IOStats ioStats) {
        return 0;
    }

    @Override
    public void addRead(long startTime, IOStats ioStats) {
    }

    @Override
    public void addWrite(long startTime, IOStats ioStats) {
    }

    @Override
    public void addTask(long startTime, IOStats ioStats) {
    }
}
