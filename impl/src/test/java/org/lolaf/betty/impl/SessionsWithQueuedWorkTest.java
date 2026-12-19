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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class SessionsWithQueuedWorkTest {

    private final SessionsWithQueuedWork sessions;
    private final IOSessionImpl first;
    private final IOSessionImpl second;
    private final SessionsWithQueuedWork.Entry firstEntry;
    private final SessionsWithQueuedWork.Entry secondEntry;

    SessionsWithQueuedWorkTest() {
        this.sessions = new SessionsWithQueuedWork();
        this.first = mock(IOSessionImpl.class);
        this.second = mock(IOSessionImpl.class);
        this.firstEntry = new SessionsWithQueuedWork.Entry(first);
        this.secondEntry = new SessionsWithQueuedWork.Entry(second);
    }

    @Test
    void eachSessionIsListedOnceInTheOrderAdded() {
        assertThat(sessions.add(firstEntry)).isTrue();
        assertThat(sessions.add(secondEntry)).isTrue();
        assertThat(sessions.add(firstEntry)).isFalse();

        assertThat(drain()).containsExactly(first, second);
        assertThat(sessions.isEmpty()).isTrue();
    }

    @Test
    void aSessionCanBeListedAgainWhileItIsHandled() {
        sessions.add(firstEntry);
        sessions.add(secondEntry);

        sessions.drainTo(session -> {
            if (session == first) {
                assertThat(sessions.add(firstEntry)).isTrue();
            }
        });

        assertThat(drain()).containsExactly(first);
    }

    private List<IOSessionImpl> drain() {
        List<IOSessionImpl> drained = new ArrayList<>();
        sessions.drainTo(drained::add);
        return drained;
    }
}
