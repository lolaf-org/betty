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
package org.lolaf.betty.api.lb;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.io.IOWorker;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

/**
 * Picks for each worker the CPU that takes its RX queue's interrupts, and never the same CPU for two workers, of one
 * group or of two: workers that spin would fight for it.
 */
@Slf4j
final class RxQueueCpus {

    private static final String SPREAD_INTERRUPTS = "Give each RX queue's interrupt its own CPU to have them pinned";

    private final IntFunction<OptionalInt> cpuOfNapiId;
    private final Map<Integer, IOWorker> workerByCpu;
    private final Set<String> warnings;

    RxQueueCpus(IntFunction<OptionalInt> cpuOfNapiId) {
        this.cpuOfNapiId = cpuOfNapiId;
        this.workerByCpu = new HashMap<>();
        this.warnings = new HashSet<>();
    }

    synchronized Map<IOWorker, Integer> select(IOWorker[] ioWorkers, Map<IOWorker, Set<Integer>> napiIdsByWorker) {
        List<IOWorker> group = Arrays.asList(ioWorkers);
        Map<IOWorker, Integer> previous = new HashMap<>();
        workerByCpu.forEach((cpu, worker) -> previous.put(worker, cpu));
        workerByCpu.values().removeIf(worker -> group.contains(worker) || !worker.isStarted());
        Map<Integer, List<IOWorker>> candidatesByCpu = new TreeMap<>();
        napiIdsByWorker.forEach((worker, napiIds) -> cpuOf(worker, napiIds)
                .ifPresent(cpu -> candidatesByCpu.computeIfAbsent(cpu, c -> new ArrayList<>()).add(worker)));
        Map<IOWorker, Integer> selected = new LinkedHashMap<>();
        candidatesByCpu.forEach((cpu, candidates) -> {
            if (candidates.size() > 1 || workerByCpu.containsKey(cpu)) {
                warnOnce("CPU " + cpu + " takes the interrupts of the RX queues of several IO workers, "
                        + namesOf(candidates, workerByCpu.get(cpu)) + ": leaving " + namesOf(candidates, null) + " unpinned. "
                        + SPREAD_INTERRUPTS);
            } else {
                workerByCpu.put(cpu, candidates.get(0));
                selected.put(candidates.get(0), cpu);
            }
        });
        for (IOWorker worker : ioWorkers) {
            logChange(worker, napiIdsByWorker.get(worker), previous.get(worker), selected.get(worker));
        }
        return selected;
    }

    private static void logChange(IOWorker worker, Set<Integer> napiIds, Integer previousCpu, Integer cpu) {
        if (Objects.equals(previousCpu, cpu)) {
            return;
        }
        if (cpu == null) {
            log.info("Unpinning {} from CPU {}: it has no session left, or its RX queue's CPU is not its own any more",
                    worker.getName(), previousCpu);
        } else if (previousCpu == null) {
            log.info("Pinning {} to CPU {}, which takes the interrupts of the RX queue its sessions arrive on (NAPI ID {})",
                    worker.getName(), cpu, napiIds);
        } else {
            log.info("Moving {} from CPU {} to CPU {}: the interrupts of its RX queue (NAPI ID {}) moved there",
                    worker.getName(), previousCpu, cpu, napiIds);
        }
    }

    private OptionalInt cpuOf(IOWorker worker, Set<Integer> napiIds) {
        // a silent session keeps the NAPI ID of a queue that may be gone, after a reset of the network card for example
        Set<Integer> cpus = napiIds.stream().map(cpuOfNapiId::apply).flatMapToInt(OptionalInt::stream).boxed()
                .collect(Collectors.toCollection(TreeSet::new));
        if (cpus.isEmpty()) {
            warnOnce("The CPU taking the interrupts of the RX queue with NAPI ID " + napiIds + " cannot be found: leaving "
                    + worker.getName() + " unpinned. It needs Linux 6.8, a driver that reports the queue's interrupt, "
                    + "and an interrupt delivered to a single CPU");
        }
        if (cpus.size() > 1) {
            warnOnce(worker.getName() + " serves RX queues whose interrupts are taken by several CPUs, " + cpus
                    + ": leaving it unpinned. Configure one IO thread per RX queue to have it pinned");
            return OptionalInt.empty();
        }
        return cpus.stream().mapToInt(Integer::intValue).findFirst();
    }

    private static Set<String> namesOf(List<IOWorker> workers, IOWorker other) {
        Set<String> names = workers.stream().map(IOWorker::getName).collect(Collectors.toCollection(TreeSet::new));
        if (other != null) {
            names.add(other.getName());
        }
        return names;
    }

    private void warnOnce(String warning) {
        if (warnings.add(warning)) {
            log.warn("{}", warning);
        }
    }
}
