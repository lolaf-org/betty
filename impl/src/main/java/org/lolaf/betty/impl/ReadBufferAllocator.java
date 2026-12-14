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

import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.ReadBufferFullException;
import org.lolaf.betty.api.settings.IOSettings;

import java.nio.ByteBuffer;

/**
 * Allocates and grows the read buffers of a session.
 */
final class ReadBufferAllocator {

    private final IOSession session;
    private final IOSettings ioSettings;

    ReadBufferAllocator(IOSession session, IOSettings ioSettings) {
        this.session = session;
        this.ioSettings = ioSettings;
    }

    ByteBuffer allocate(int capacity) {
        return ioSettings.isReadDirectBuffer() ? ByteBuffer.allocateDirect(capacity) : ByteBuffer.allocate(capacity);
    }

    /**
     * Returns a <b>write mode</b> buffer with room for {@code requiredFreeSpace} more bytes, keeping what {@code buffer}
     * holds, or {@code buffer} itself when it has the room already. Not limited by {@link IOSettings#getMaxReadBufferSize()}.
     */
    ByteBuffer ensureRoom(ByteBuffer buffer, int requiredFreeSpace) {
        if (buffer.remaining() >= requiredFreeSpace) {
            return buffer;
        }
        return allocate(buffer.position() + requiredFreeSpace).put(buffer.flip());
    }

    /**
     * Returns a <b>write mode</b> buffer holding what {@code buffer} holds, sized by
     * {@link IOSettings#getReadBufferGrowthStrategy()} but never below {@code requiredFreeSpace} bytes of room nor
     * above {@code maxCapacity}.
     *
     * @throws ReadBufferFullException when the room does not fit within {@code maxCapacity}, or growth is disabled
     */
    ByteBuffer grow(ByteBuffer buffer, int requiredFreeSpace, int maxCapacity) throws ReadBufferFullException {
        boolean growthDisabled = ioSettings.getMaxReadBufferSize() == ioSettings.getReadBufferSize();
        long neededCapacity = (long) buffer.position() + requiredFreeSpace;
        if (growthDisabled || neededCapacity > maxCapacity) {
            throw new ReadBufferFullException(session.getId(), maxCapacity);
        }
        int requested = ioSettings.getReadBufferGrowthStrategy().grow(buffer.duplicate().flip().asReadOnlyBuffer(), buffer.capacity(), maxCapacity);
        int capacity = (int) Math.min(Math.max(requested, neededCapacity), maxCapacity);
        return allocate(capacity).put(buffer.flip());
    }
}
