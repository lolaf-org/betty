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

import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.io.IOWriter.ByteBufferBuilder;
import org.lolaf.betty.api.settings.IOSettings;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Counts the bytes a session has left to write, and tells the listener when they cross the watermarks.
 */
final class WriteWatermark {

    private final boolean enabled;
    private final int highWatermark;
    private final int lowWatermark;
    private final IOSession session;
    private final IOEventsListener ioEventsListener;
    // the sender thread counts the enqueues and the IO worker the dequeues
    private final AtomicInteger inFlightBytes;
    private final AtomicBoolean highWatermarkReached;

    WriteWatermark(IOSettings ioSettings, IOSession session, IOEventsListener ioEventsListener) {
        this.highWatermark = ioSettings.getWriteHighWatermark();
        this.lowWatermark = ioSettings.getWriteLowWatermark();
        this.enabled = highWatermark > 0 && lowWatermark > 0;
        if (enabled && highWatermark < lowWatermark) {
            throw new IllegalStateException("writeHighWatermark cannot be smaller than writeLowWatermark");
        }
        this.session = session;
        this.ioEventsListener = ioEventsListener;
        this.inFlightBytes = new AtomicInteger();
        this.highWatermarkReached = new AtomicBoolean();
    }

    boolean isEnabled() {
        return enabled;
    }

    /**
     * Returns the bytes counted in, to give to {@link #onDequeued} if the message is refused.
     */
    int onEnqueued(ByteBuffer message) {
        return enabled ? onEnqueued(message.position()) : 0;
    }

    int onEnqueued(ByteBufferBuilder byteBufferBuilder) {
        return enabled ? onEnqueued(byteBufferBuilder.getEstimatedByteBufferSize()) : 0;
    }

    private int onEnqueued(int bytesCount) {
        // what the add returned, never a second read: the other thread moves the same counter, and re-reading it
        // reports a total that has already left the edge being announced
        int inFlight = inFlightBytes.addAndGet(bytesCount);
        if (inFlight >= highWatermark && highWatermarkReached.compareAndSet(false, true)) {
            ioEventsListener.onWatermarkEvent(session, true, inFlight);
        }
        return bytesCount;
    }

    void onDequeued(int bytesCount) {
        if (!enabled) {
            return;
        }
        int inFlight = inFlightBytes.addAndGet(-bytesCount);
        if (inFlight <= lowWatermark && highWatermarkReached.compareAndSet(true, false)) {
            ioEventsListener.onWatermarkEvent(session, false, inFlight);
        }
    }
}
