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

import lombok.Value;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

/** What the whole host did so far, as the kernel counts it: interrupts handled for a thread are not in its own CPU time. */
@Value
class HostCounters {

    private static final Path NETWORK = Path.of("/proc/net/netstat");
    private static final Path CPU = Path.of("/proc/stat");
    private static final String BUSY_POLLED_PACKETS = "BusyPollRxPackets";
    private static final int MICROS_PER_TICK = 10_000;
    private static final int USER = 1;
    private static final int NICE = 2;
    private static final int SYSTEM = 3;
    private static final int IRQ = 6;
    private static final int SOFT_IRQ = 7;

    long nanoTime;
    long busyPolledPackets;
    long cpuMicros;

    static HostCounters read() throws IOException {
        return new HostCounters(System.nanoTime(), busyPolledPacketsSoFar(), cpuMicrosSoFar());
    }

    /** The file holds pairs of lines: the counter names of a protocol, then their values in the same order. */
    private static long busyPolledPacketsSoFar() throws IOException {
        List<String> lines = Files.readAllLines(NETWORK);
        for (int i = 0; i + 1 < lines.size(); i += 2) {
            int column = Arrays.asList(lines.get(i).split(" ")).indexOf(BUSY_POLLED_PACKETS);
            if (column >= 0) {
                return Long.parseLong(lines.get(i + 1).split(" ")[column]);
            }
        }
        throw new IllegalStateException("No " + BUSY_POLLED_PACKETS + " in " + NETWORK);
    }

    private static long cpuMicrosSoFar() throws IOException {
        String[] ticks = Files.readAllLines(CPU).get(0).trim().split("\\s+");
        return Arrays.stream(new int[]{USER, NICE, SYSTEM, IRQ, SOFT_IRQ}).mapToLong(i -> Long.parseLong(ticks[i])).sum() * MICROS_PER_TICK;
    }
}
