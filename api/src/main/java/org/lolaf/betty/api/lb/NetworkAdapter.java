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

import lombok.Value;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Optional;

/**
 * A physical network adapter and the number of queues it spreads received packets over.
 */
@Slf4j
@Value
class NetworkAdapter {

    private static final Path INTERFACES = Paths.get("/sys/class/net");

    String name;
    int rxQueues;

    static Optional<NetworkAdapter> owning(InetAddress localAddress) {
        try {
            NetworkInterface networkInterface = NetworkInterface.getByInetAddress(localAddress);
            return networkInterface == null ? Optional.empty() : read(INTERFACES, networkInterface.getName());
        } catch (IOException e) {
            log.debug("Unable to find the network adapter of {}", localAddress, e);
            return Optional.empty();
        }
    }

    /**
     * Empty for an interface without a device behind it, such as a bond, a VLAN or a container's: its own queue count
     * says nothing about the adapter that receives its packets.
     */
    static Optional<NetworkAdapter> read(Path interfaces, String name) throws IOException {
        Path networkInterface = interfaces.resolve(name);
        if (!Files.exists(networkInterface.resolve("device"))) {
            return Optional.empty();
        }
        int rxQueues = 0;
        try (DirectoryStream<Path> queues = Files.newDirectoryStream(networkInterface.resolve("queues"), "rx-*")) {
            for (Path ignored : queues) {
                rxQueues++;
            }
        }
        return rxQueues == 0 ? Optional.empty() : Optional.of(new NetworkAdapter(name, rxQueues));
    }
}
