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
package org.lolaf.betty.api;

import org.junit.jupiter.api.Test;
import org.lolaf.betty.api.Startable.SimpleStartable;
import org.lolaf.betty.api.Startable.StartStopException;
import org.lolaf.betty.api.Startable.VoidStartable;
import org.lolaf.ringos.Deadline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StartableTest {

    @Test
    void aSimpleStartableDoesItsWorkOncePerStartAndPerStop() {
        Engine engine = new Engine();

        assertThat(engine.start().start()).isSameAs(engine);
        assertThat(engine.isStarted()).isTrue();
        assertThat(engine.starts).isEqualTo(1);

        assertThat(engine.stop(Deadline.immediate()).stop(Deadline.immediate())).isSameAs(engine);
        assertThat(engine.isStarted()).isFalse();
        assertThat(engine.stops).isEqualTo(1);
    }

    @Test
    void stoppingASimpleStartableNeverStartedDoesNoWork() {
        Engine engine = new Engine();

        engine.stop(Deadline.immediate());

        assertThat(engine.stops).isZero();
    }

    @Test
    void aStartThatFailsLeavesItStoppedAndCanBeRetried() {
        Engine engine = new Engine();
        engine.failure = new StartStopException("no port to bind");

        assertThatThrownBy(engine::start).isSameAs(engine.failure);
        assertThat(engine.isStarted()).isFalse();

        engine.failure = null;
        engine.start();

        assertThat(engine.isStarted()).isTrue();
        assertThat(engine.starts).isEqualTo(1);
    }

    @Test
    void aVoidStartableOnlyTracksWhetherItIsStarted() {
        VoidStartable<Object> nothingToStart = new VoidStartable<Object>() {
        };

        assertThat(nothingToStart.isStarted()).isFalse();
        assertThat(nothingToStart.start()).isSameAs(nothingToStart);
        assertThat(nothingToStart.isStarted()).isTrue();
        assertThat(nothingToStart.stop(Deadline.immediate())).isSameAs(nothingToStart);
        assertThat(nothingToStart.isStarted()).isFalse();
    }

    @Test
    void aStartStopExceptionCarriesItsMessageAndItsCause() {
        Exception cause = new IllegalStateException("port in use");

        assertThat(new StartStopException("cannot bind")).hasMessage("cannot bind").hasNoCause();
        assertThat(new StartStopException(cause)).hasCause(cause);
        assertThat(new StartStopException("cannot bind", cause)).hasMessage("cannot bind").hasCause(cause);
    }

    private static final class Engine extends SimpleStartable<Engine> {

        private int starts;
        private int stops;
        private StartStopException failure;

        @Override
        protected void startMe() {
            if (failure != null) {
                throw failure;
            }
            starts++;
        }

        @Override
        protected void stopMe(Deadline stopDeadline) {
            stops++;
        }
    }
}
