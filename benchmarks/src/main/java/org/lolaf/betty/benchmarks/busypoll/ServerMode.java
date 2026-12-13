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
package org.lolaf.betty.benchmarks.busypoll;

import lombok.RequiredArgsConstructor;
import org.lolaf.betty.api.ss.BusyPollSelectStrategy;
import org.lolaf.betty.api.ss.IdleStrategySelectStrategy;
import org.lolaf.betty.api.ss.SelectStrategy;
import org.lolaf.betty.api.ss.WakeupSelectStrategy;
import org.lolaf.ringos.idling.BusySpinIdleStrategy;

import java.time.Duration;
import java.util.function.Function;

/** How the server's IO threads wait. */
@RequiredArgsConstructor
enum ServerMode {

    SPIN(busyPollTime -> new IdleStrategySelectStrategy(BusySpinIdleStrategy::getInstance)),
    WAKEUP(busyPollTime -> new WakeupSelectStrategy(ServerMode.SELECT_TIMEOUT_MILLIS)),
    BUSY_POLL(BusyPollSelectStrategy::new);

    private static final int SELECT_TIMEOUT_MILLIS = 10;

    private final Function<Duration, SelectStrategy> selectStrategyFactory;

    SelectStrategy selectStrategy(Duration busyPollTime) {
        return selectStrategyFactory.apply(busyPollTime);
    }
}
