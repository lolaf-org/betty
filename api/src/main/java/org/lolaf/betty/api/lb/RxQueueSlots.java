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

import java.util.Arrays;

/**
 * Numbers NAPI IDs from zero in the order they are first seen. Lock-free once an ID is known.
 */
final class RxQueueSlots {

    private volatile int[] napiIdsBySlot;

    RxQueueSlots() {
        this.napiIdsBySlot = new int[0];
    }

    int slotOf(int napiId) {
        int slot = find(napiId);
        return slot >= 0 ? slot : register(napiId);
    }

    private synchronized int register(int napiId) {
        int slot = find(napiId);
        if (slot >= 0) {
            return slot;
        }
        int[] napiIds = napiIdsBySlot;
        int[] grown = Arrays.copyOf(napiIds, napiIds.length + 1);
        grown[napiIds.length] = napiId;
        napiIdsBySlot = grown;
        return napiIds.length;
    }

    private int find(int napiId) {
        int[] napiIds = napiIdsBySlot;
        for (int slot = 0; slot < napiIds.length; slot++) {
            if (napiIds[slot] == napiId) {
                return slot;
            }
        }
        return -1;
    }
}
