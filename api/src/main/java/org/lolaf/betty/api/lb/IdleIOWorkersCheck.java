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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.channels.NetworkChannel;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Warns once per group when it has more workers than its network adapters have RX queues: {@link NapIdLoadBalancer}
 * gives a queue to one worker, so the others stay without sessions.
 */
@Slf4j
final class IdleIOWorkersCheck {

    private final Function<InetAddress, Optional<NetworkAdapter>> adapterOwning;
    private final Map<IOWorker, GroupAdapters> adaptersByFirstWorker;

    IdleIOWorkersCheck(Function<InetAddress, Optional<NetworkAdapter>> adapterOwning) {
        this.adapterOwning = adapterOwning;
        this.adaptersByFirstWorker = Collections.synchronizedMap(new WeakHashMap<>());
    }

    /**
     * @param channel a channel that received packets from an RX queue, so never one over loopback
     */
    void onChannel(NetworkChannel channel, IOWorker[] ioWorkers) throws IOException {
        SocketAddress localAddress = channel.getLocalAddress();
        if (localAddress instanceof InetSocketAddress) {
            adaptersByFirstWorker.computeIfAbsent(ioWorkers[0], firstWorker -> new GroupAdapters())
                    .onLocalAddress(((InetSocketAddress) localAddress).getAddress(), ioWorkers);
        }
    }

    private final class GroupAdapters {

        private final Set<InetAddress> seenAddresses;
        private final Map<String, Integer> rxQueuesByAdapter;
        private boolean unknownAdapter;
        private boolean warned;

        private GroupAdapters() {
            this.seenAddresses = ConcurrentHashMap.newKeySet();
            this.rxQueuesByAdapter = new HashMap<>();
        }

        private void onLocalAddress(InetAddress localAddress, IOWorker[] ioWorkers) {
            if (seenAddresses.add(localAddress)) {
                onNewLocalAddress(localAddress, ioWorkers);
            }
        }

        private synchronized void onNewLocalAddress(InetAddress localAddress, IOWorker[] ioWorkers) {
            adapterOwning.apply(localAddress).ifPresentOrElse(
                    adapter -> rxQueuesByAdapter.put(adapter.getName(), adapter.getRxQueues()),
                    () -> unknownAdapter = true);
            int rxQueues = rxQueuesByAdapter.values().stream().mapToInt(Integer::intValue).sum();
            if (!warned && !unknownAdapter && ioWorkers.length > rxQueues) {
                warned = true;
                log.warn("The group of {} has {} IO threads, but the network adapters its sessions use so far {} only have "
                                + "{} RX queue(s). NapIdLoadBalancer gives each queue to one IO thread, so the other threads stay "
                                + "without sessions: configure at most one IO thread per queue, or another load balancer",
                        ioWorkers[0].getName(), ioWorkers.length, new TreeSet<>(rxQueuesByAdapter.keySet()), rxQueues);
            }
        }
    }
}
