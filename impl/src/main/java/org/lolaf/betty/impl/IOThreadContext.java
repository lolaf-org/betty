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

import lombok.extern.slf4j.Slf4j;
import org.lolaf.ringos.threading.FastThreadLocal;

import java.util.concurrent.TimeUnit;

/**
 * What belongs to an IO thread rather than to one of its sessions. Set only on IO threads, so its presence tells them apart.
 */
@Slf4j
final class IOThreadContext {

    private static final long WAIT_WARNING_DELAY_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final FastThreadLocal<IOThreadContext> CURRENT = new FastThreadLocal<>();
    private long waitStartTime;
    private boolean waitWarned;

    static void attachToCurrentThread() {
        CURRENT.set(new IOThreadContext());
    }

    static boolean isIOThread() {
        return CURRENT.getIfExists() != null;
    }

    static void onQueueWaitStart() {
        IOThreadContext context = CURRENT.getIfExists();
        if (context != null) {
            context.waitStartTime = System.nanoTime();
            context.waitWarned = false;
        }
    }

    /**
     * Warns once per wait when an IO thread has waited long for the queue of another IO thread's session: two IO threads
     * doing so for each other's sessions wait for ever.
     */
    static void onQueueWaitRetry(IOSessionImpl session) {
        IOThreadContext context = CURRENT.getIfExists();
        if (context != null) {
            context.warnOnceIfWaitingTooLong(session);
        }
    }

    private void warnOnceIfWaitingTooLong(IOSessionImpl session) {
        if (!waitWarned && System.nanoTime() - waitStartTime > WAIT_WARNING_DELAY_NANOS) {
            waitWarned = true;
            log.warn("IO thread {} has waited more than {} s for room in the queue of IOSession {}, served by IO thread {}. "
                            + "Two IO threads that wait for each other's sessions wait for ever, see "
                            + "https://betty.lolaf.org/threading-model/#forwarding-between-sessions",
                    Thread.currentThread().getName(), TimeUnit.NANOSECONDS.toSeconds(WAIT_WARNING_DELAY_NANOS), session.getId(),
                    session.getIoWorkerThread().getName());
        }
    }
}
