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
import org.lolaf.ringos.clib.CLibrary;

import java.util.BitSet;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Moves one IO thread to a CPU and back to the CPUs it had. Only ever called by that thread: Linux applies an affinity to
 * the thread asking for it.
 */
@Slf4j
class IOThreadPinning {

    private final Supplier<CLibrary> cLibrarySupplier;
    private BitSet cpusBeforePinning;
    private Integer refusedCpu;

    /**
     * @param cLibrarySupplier only called by the first pinning, so that an application that never pins loads no native code
     */
    IOThreadPinning(Supplier<CLibrary> cLibrarySupplier) {
        this.cLibrarySupplier = cLibrarySupplier;
        this.cpusBeforePinning = null;
        this.refusedCpu = null;
    }

    /**
     * Gives the thread the CPUs it had before when the new one is refused: it must not stay on one that may now be
     * another worker's. Asking again for a refused CPU only warns the first time.
     *
     * @param cpu the CPU to run on, or null to get back the CPUs the thread had before it was first pinned
     * @return false if it was refused
     */
    boolean pinTo(Integer cpu) {
        CLibrary cLibrary = cLibrarySupplier.get();
        String threadName = Thread.currentThread().getName();
        if (cpusBeforePinning == null) {
            BitSet currentCpus = cLibrary.getThreadAffinity();
            if (currentCpus.isEmpty()) {
                if (isNewRefusal(cpu)) {
                    log.warn("IO thread {} cannot be pinned to CPU {}: this platform does not support it", threadName, cpu);
                }
                return false;
            }
            cpusBeforePinning = currentCpus;
        }
        int errno = cpu == null ? cLibrary.setThreadAffinity(cpusBeforePinning) : cLibrary.setThreadAffinity(cpu.intValue());
        Object cpus = cpu == null ? cpusBeforePinning : cpu;
        if (errno == 0) {
            refusedCpu = null;
            log.info("IO thread {} now runs on CPU(s) {}", threadName, cpus);
            return true;
        }
        if (cpu == null || isNewRefusal(cpu)) {
            log.warn("IO thread {} cannot be moved to CPU(s) {}, errno {}: is it allowed to this process?", threadName, cpus, errno);
        }
        if (cpu != null) {
            cLibrary.setThreadAffinity(cpusBeforePinning);
        }
        return false;
    }

    private boolean isNewRefusal(Integer cpu) {
        boolean newRefusal = !Objects.equals(cpu, refusedCpu);
        refusedCpu = cpu;
        return newRefusal;
    }
}
