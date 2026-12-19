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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * The sessions of one worker whose {@link SessionQueue} holds messages or tasks its IO thread has yet to handle. Any
 * thread adds to it, the IO thread empties it. A linked list of entries that live as long as their session, so that
 * adding one does not allocate.
 */
final class SessionsWithQueuedWork {

    private final AtomicReference<Entry> lastAdded;

    SessionsWithQueuedWork() {
        this.lastAdded = new AtomicReference<>();
    }

    private static Entry inOrderAdded(Entry lastAdded) {
        Entry first = null;
        Entry entry = lastAdded;
        while (entry != null) {
            Entry addedBefore = entry.next;
            entry.next = first;
            first = entry;
            entry = addedBefore;
        }
        return first;
    }

    /**
     * @return false when the session is already listed
     */
    boolean add(Entry entry) {
        // always an atomic write: a plain read could miss that the IO thread has just unlisted the session, and is
        // past what was queued before this call
        if (entry.listed.getAndSet(true)) {
            return false;
        }
        Entry previous;
        do {
            previous = lastAdded.get();
            entry.next = previous;
        } while (!lastAdded.compareAndSet(previous, entry));
        return true;
    }

    boolean isEmpty() {
        return lastAdded.get() == null;
    }

    /**
     * Gives each session to the consumer in the order they were added. It is unlisted just before: what is queued from
     * then on lists it again.
     */
    void drainTo(Consumer<IOSessionImpl> consumer) {
        Entry entry = inOrderAdded(lastAdded.getAndSet(null));
        while (entry != null) {
            Entry next = entry.next;
            entry.next = null;
            entry.listed.getAndSet(false);
            consumer.accept(entry.session);
            entry = next;
        }
    }

    /**
     * The place of one session in the list of whichever worker has it.
     */
    static final class Entry {

        private final IOSessionImpl session;
        private final AtomicBoolean listed;
        private Entry next;

        Entry(IOSessionImpl session) {
            this.session = session;
            this.listed = new AtomicBoolean();
        }
    }
}
