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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class NetworkAdapterTest {

    @TempDir
    private Path interfaces;

    @Test
    void countsTheReceiveQueuesOnly() throws IOException {
        Files.createDirectories(interfaces.resolve("eth0/device"));
        for (String queue : new String[]{"rx-0", "rx-1", "rx-2", "tx-0"}) {
            Files.createDirectories(interfaces.resolve("eth0/queues").resolve(queue));
        }

        assertThat(NetworkAdapter.read(interfaces, "eth0")).contains(new NetworkAdapter("eth0", 3));
    }

    @Test
    void ignoresAnInterfaceWithoutADevice() throws IOException {
        Files.createDirectories(interfaces.resolve("bond0/queues/rx-0"));

        assertThat(NetworkAdapter.read(interfaces, "bond0")).isEmpty();
    }

    @Test
    void ignoresLoopback() {
        assertThat(NetworkAdapter.owning(InetAddress.getLoopbackAddress())).isEmpty();
    }
}
