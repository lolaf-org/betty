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

import com.github.valfirst.slf4jtest.LoggingEvent;
import com.github.valfirst.slf4jtest.TestLogger;
import com.github.valfirst.slf4jtest.TestLoggerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.lolaf.ringos.clib.CLibrary;
import org.mockito.InOrder;
import org.slf4j.event.Level;

import java.util.BitSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Isolated("a warning is missed while another class is still starting SLF4J")
class IOThreadPinningTest {

    private final TestLogger logger = TestLoggerFactory.getTestLogger(IOThreadPinning.class);
    private final CLibrary cLibrary = mock(CLibrary.class);
    private final IOThreadPinning pinning = new IOThreadPinning(() -> cLibrary);

    private static BitSet cpus(int... cpus) {
        BitSet set = new BitSet();
        for (int cpu : cpus) {
            set.set(cpu);
        }
        return set;
    }

    @BeforeEach
    void clearLogs() {
        logger.clearAll();
    }

    private LoggingEvent onlyWarning() {
        return logger.getAllLoggingEvents().stream().filter(e -> Level.WARN.equals(e.getLevel())).findFirst().orElseThrow();
    }

    @Test
    void givesBackTheCpusFromBeforeTheFirstPinning() {
        when(cLibrary.getThreadAffinity()).thenReturn(cpus(0, 1, 2, 3), cpus(2));

        pinning.pinTo(2);
        pinning.pinTo(3);
        pinning.pinTo(null);

        InOrder calls = inOrder(cLibrary);
        calls.verify(cLibrary).setThreadAffinity(2);
        calls.verify(cLibrary).setThreadAffinity(3);
        calls.verify(cLibrary).setThreadAffinity(cpus(0, 1, 2, 3));
    }

    @Test
    void warnsWhenTheCpuIsRefused() {
        when(cLibrary.getThreadAffinity()).thenReturn(cpus(0, 1));
        when(cLibrary.setThreadAffinity(anyInt())).thenReturn(CLibrary.EINVAL);

        pinning.pinTo(9);

        assertThat(onlyWarning().getFormattedMessage()).contains("CPU(s) 9", "errno 22");
    }

    @Test
    void leavesItsCpuWhenTheNextOneIsRefused() {
        when(cLibrary.getThreadAffinity()).thenReturn(cpus(0, 1, 2));
        when(cLibrary.setThreadAffinity(9)).thenReturn(CLibrary.EINVAL);

        assertThat(pinning.pinTo(2)).isEqualTo(2);
        assertThat(pinning.pinTo(9)).isNull();

        InOrder calls = inOrder(cLibrary);
        calls.verify(cLibrary).setThreadAffinity(2);
        calls.verify(cLibrary).setThreadAffinity(9);
        calls.verify(cLibrary).setThreadAffinity(cpus(0, 1, 2));
    }

    @Test
    void warnsOnceAboutACpuRefusedAgain() {
        when(cLibrary.getThreadAffinity()).thenReturn(cpus(0, 1));
        when(cLibrary.setThreadAffinity(9)).thenReturn(CLibrary.EINVAL, CLibrary.EINVAL, 0);

        assertThat(pinning.pinTo(9)).isNull();
        assertThat(pinning.pinTo(9)).isNull();
        assertThat(logger.getAllLoggingEvents()).hasSize(1);

        assertThat(pinning.pinTo(9)).isEqualTo(9);
    }

    @Test
    void warnsWhenThePlatformHasNoAffinity() {
        when(cLibrary.getThreadAffinity()).thenReturn(new BitSet());

        pinning.pinTo(1);

        verify(cLibrary, never()).setThreadAffinity(anyInt());
        assertThat(onlyWarning().getFormattedMessage()).contains("does not support it");
    }

    @Test
    void tellsItIsStillPinnedWhenItsCpusAreRefused() {
        when(cLibrary.getThreadAffinity()).thenReturn(cpus(0, 1));
        when(cLibrary.setThreadAffinity(cpus(0, 1))).thenReturn(CLibrary.EINVAL, CLibrary.EINVAL, 0);

        assertThat(pinning.pinTo(2)).isEqualTo(2);
        assertThat(pinning.pinTo(null)).isEqualTo(2);
        assertThat(pinning.pinTo(null)).isEqualTo(2);
        assertThat(logger.getAllLoggingEvents()).filteredOn(e -> Level.WARN.equals(e.getLevel())).singleElement()
                .extracting(LoggingEvent::getFormattedMessage).asString().contains("CPU(s) {0, 1}", "It runs on CPU(s) 2");

        assertThat(pinning.pinTo(null)).isNull();
    }

    @Test
    void loadsNoNativeCodeToReleaseAThreadThatWasNeverPinned() {
        assertThat(new IOThreadPinning(() -> {
            throw new AssertionError("native code loaded");
        }).pinTo(null)).isNull();
    }
}
