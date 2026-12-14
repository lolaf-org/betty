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
package org.lolaf.betty.benchmarks;

import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.ringos.clib.CLibraryApi;

import java.util.BitSet;
import java.util.stream.IntStream;

@Slf4j
@UtilityClass
public class CorePinning {

    private static final int[] ALLOWED_CPUS = allowedCpus();

    /**
     * The CPU of a physical core, counted back from the last one this process may use: {@code taskset} does not stop a
     * thread from pinning itself elsewhere. Takes the second half of the CPUs for the hyper-threads of the first.
     */
    public static int cpuFromLastCore(int offset) {
        return ALLOWED_CPUS[Math.floorMod(ALLOWED_CPUS.length / 2 - 1 - offset, ALLOWED_CPUS.length)];
    }

    /**
     * Pins the calling thread, and logs a warning when it cannot: the run is then not comparable to others.
     */
    public static void pinCurrentThreadTo(int core) {
        int errno = CLibraryApi.get().setThreadAffinity(core);
        if (errno != 0) {
            log.warn("Cannot pin {} to core {}, errno {}", Thread.currentThread().getName(), core, errno);
        }
    }

    private static int[] allowedCpus() {
        BitSet cpus = CLibraryApi.get().getThreadAffinity();
        return cpus.isEmpty() ? IntStream.range(0, Runtime.getRuntime().availableProcessors()).toArray() : cpus.stream().toArray();
    }
}
