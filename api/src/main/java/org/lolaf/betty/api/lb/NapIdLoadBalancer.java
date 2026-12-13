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

import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWorker;
import org.lolaf.betty.api.io.IOWorkerLoadBalancer;
import org.lolaf.ringos.clib.RxQueues;
import jdk.net.ExtendedSocketOptions;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.SocketOption;
import java.nio.channels.NetworkChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Stream;

/**
 * NIC-aware {@link IOWorkerLoadBalancer} that groups the sessions fed by the same NIC RX queue onto the
 * same {@link IOWorker}, using the kernel's NAPI ID from {@code ExtendedSocketOptions.SO_INCOMING_NAPI_ID}.
 * Their inbound packets are then handed to one IO thread instead of being scattered across workers, so the
 * queue's softirq context has a single consumer. Use at most one worker per RX queue: the others stay without
 * sessions, which is logged as a warning.
 *
 * <p><b>Placement.</b> {@link #selectIOWorker(NetworkChannel, IOWorker[])} reads {@code SO_INCOMING_NAPI_ID}
 * and resolves it through the group's slots: each distinct NAPI ID takes the next one on first sight, and
 * the worker is {@code slot % ioWorkers.length}. They are needed because a NAPI ID is not a queue
 * index: the kernel allocates it from a global counter that starts above {@code NR_CPUS} so it can never be
 * confused with a CPU id, which on a distro kernel built with {@code CONFIG_NR_CPUS=8192} means the first
 * queue reports 8193. The ID is {@code 0} until the socket has received traffic, in which case placement
 * falls back to {@link MinRegisteredSessionLoadBalancer} and the periodic {@link #rebalance(IOWorker[])}
 * corrects it once the queue is known.
 *
 * <p><b>Rebalancing.</b> {@link #rebalance(IOWorker[])} walks every registered session, re-reads its NAPI
 * ID, and emits a {@link SessionMove} whenever the implied worker differs from the current owner — fixing
 * up initial placements that landed on the fallback worker and following any NIC-side rebalancing of RX
 * queues over the session's lifetime.
 *
 * <p><b>Pinning.</b> {@link #getPinningInstance()} also moves each worker to the CPU taking its queue's interrupts, and
 * follows an interrupt that moves. It needs {@code ioWorkersRebalanceInterval}, since it does so after each rebalance, and
 * Linux 6.8. Two workers are never given the same CPU: when the interrupts of their queues share one, they stay unpinned
 * and a warning is logged. A thread started from a pinned IO thread inherits its CPU.
 *
 * <p><b>Requirements.</b> JDK 15+ for {@code ExtendedSocketOptions.SO_INCOMING_NAPI_ID}, and a Linux kernel
 * and driver that expose NAPI IDs. Loopback reports {@code 0}, so over loopback this balancer only ever
 * uses its fallback.
 *
 * <p>Obtain it via {@link #getInstance()} or {@link #getPinningInstance()}. Each worker group has slots of its own, so the
 * queues of another group's network card never leave its workers without sessions.
 */
@Slf4j
public final class NapIdLoadBalancer implements IOWorkerLoadBalancer {

    private static final SocketOption<Integer> NAPID_SO = getNapIdSo();
    private static final MinRegisteredSessionLoadBalancer FALLBACK = MinRegisteredSessionLoadBalancer.getInstance();
    private static final NapIdLoadBalancer INSTANCE = new NapIdLoadBalancer(false, RxQueues::cpuOf, NetworkAdapter::owning);
    private static final NapIdLoadBalancer PINNING_INSTANCE = new NapIdLoadBalancer(true, RxQueues::cpuOf, NetworkAdapter::owning);

    private final boolean pinning;
    private final Map<IOWorker, RxQueueSlots> slotsByFirstWorker;
    private final RxQueueCpus rxQueueCpus;
    private final IdleIOWorkersCheck idleIOWorkersCheck;

    NapIdLoadBalancer(boolean pinning, IntFunction<OptionalInt> cpuOfNapiId,
                      Function<InetAddress, Optional<NetworkAdapter>> adapterOwning) {
        this.pinning = pinning;
        this.slotsByFirstWorker = Collections.synchronizedMap(new WeakHashMap<>());
        this.rxQueueCpus = new RxQueueCpus(cpuOfNapiId);
        this.idleIOWorkersCheck = new IdleIOWorkersCheck(adapterOwning);
    }

    /**
     * The shared instance that leaves the workers on the CPUs they started with.
     *
     * @return the singleton
     */
    public static NapIdLoadBalancer getInstance() {
        return INSTANCE;
    }

    /**
     * The shared instance that also pins each worker to the CPU taking its RX queue's interrupts. Prefer
     * {@link #getInstance()} with {@link org.lolaf.betty.api.ss.BusyPollSelectStrategy}, which barely uses them.
     *
     * @return the pinning singleton
     */
    public static NapIdLoadBalancer getPinningInstance() {
        return PINNING_INSTANCE;
    }

    /**
     * The NAPI ID the kernel reports for a channel, {@code 0} when it has none — nothing has been received on the
     * socket yet, or the packets never came off a NIC queue, as with anything delivered locally. The ID identifies
     * the RX queue, never a CPU, and is only comparable to another ID read on the same host.
     *
     * @param networkChannel the channel to query
     * @return the NAPI ID, or {@code 0}
     * @throws IOException if the option cannot be read
     */
    public static int napIdOf(NetworkChannel networkChannel) throws IOException {
        return networkChannel.getOption(NAPID_SO);
    }

    private static SocketOption<Integer> getNapIdSo() {
        Field[] soFields = ExtendedSocketOptions.class.getDeclaredFields();
        Field napiIdField = Stream.of(soFields).filter(f -> f.getName().equals("SO_INCOMING_NAPI_ID"))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Unable to find ExtendedSocketOptions.SO_INCOMING_NAPI_ID, make sure you run a JDK version 15+"));
        try {
            return (SocketOption<Integer>) napiIdField.get(null);
        } catch (Exception e) {
            throw new IllegalStateException("Unable to get socket option ExtendedSocketOptions.SO_INCOMING_NAPI_ID", e);
        }
    }

    @Override
    public IOWorker selectIOWorker(NetworkChannel networkChannel, IOWorker[] ioWorkers) {
        int ioWorkerArrayIndexId = getIOWorkerArrayIndex(networkChannel, ioWorkers);
        if (ioWorkerArrayIndexId >= 0) {
            IOWorker selected = ioWorkers[ioWorkerArrayIndexId];
            log.info("NetworkChannel {} assigned to IOWorker {}", networkChannel, selected.getName());
            return selected;
        }
        return FALLBACK.selectIOWorker(networkChannel, ioWorkers);
    }

    @Override
    public List<SessionMove> rebalance(IOWorker[] ioWorkers) {
        List<SessionMove> moves = new ArrayList<>();
        for (int currentIdx = 0; currentIdx < ioWorkers.length; currentIdx++) {
            IOWorker current = ioWorkers[currentIdx];
            for (IOSession session : current.getRegisteredSessions()) {
                NetworkChannel channel = session.getNetworkChannel();
                if (channel == null) {
                    continue;
                }
                int ioWorkerArrayIndexId = getIOWorkerArrayIndex(channel, ioWorkers);
                if (ioWorkerArrayIndexId >= 0 && ioWorkerArrayIndexId != currentIdx) {
                    moves.add(new SessionMove(session, ioWorkers[ioWorkerArrayIndexId]));
                }
            }
        }
        return moves;
    }

    @Override
    public boolean pinsIOWorkers() {
        return pinning;
    }

    @Override
    public Map<IOWorker, Integer> selectCpus(IOWorker[] ioWorkers) {
        return pinning ? rxQueueCpus.select(ioWorkers, napiIdsByWorker(ioWorkers)) : Map.of();
    }

    private Map<IOWorker, Set<Integer>> napiIdsByWorker(IOWorker[] ioWorkers) {
        Map<IOWorker, Set<Integer>> napiIdsByWorker = new LinkedHashMap<>();
        RxQueueSlots slots = slotsOf(ioWorkers);
        for (int i = 0; i < ioWorkers.length; i++) {
            for (IOSession session : ioWorkers[i].getRegisteredSessions()) {
                int napiId = napiIdOf(session);
                boolean belongsToWorker = napiId != 0 && slots.slotOf(napiId) % ioWorkers.length == i;
                if (belongsToWorker) {
                    napiIdsByWorker.computeIfAbsent(ioWorkers[i], worker -> new HashSet<>()).add(napiId);
                }
            }
        }
        return napiIdsByWorker;
    }

    private RxQueueSlots slotsOf(IOWorker[] group) {
        return slotsByFirstWorker.computeIfAbsent(group[0], firstWorker -> new RxQueueSlots());
    }

    private static int napiIdOf(IOSession session) {
        NetworkChannel channel = session.getNetworkChannel();
        try {
            return channel == null ? 0 : napIdOf(channel);
        } catch (IOException e) {
            log.debug("No NAPI ID for session {}, it is probably closed", session.getId(), e);
            return 0;
        }
    }

    private int getIOWorkerArrayIndex(NetworkChannel networkChannel, IOWorker[] ioWorkers) {
        if (ioWorkers.length == 0) {
            return -1;
        }
        try {
            int napId = napIdOf(networkChannel);
            if (napId == 0) {
                // 0 when the socket is not bound or no traffic has been received yet
                log.debug("NAPI ID for channel {} is not yet assigned", networkChannel);
                return -1;
            }
            idleIOWorkersCheck.onChannel(networkChannel, ioWorkers);
            int slot = slotsOf(ioWorkers).slotOf(napId);
            log.debug("NetworkChannel {} has RX queue Id {} in slot {}", networkChannel, napId, slot);
            return slot % ioWorkers.length;
        } catch (IOException e) {
            log.error("Failed to retrieve SO_INCOMING_NAPI_ID", e);
            return -1;
        }
    }
}
