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

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOWriter.MessageSentCallback;
import org.lolaf.betty.api.io.ReleasableMessageSendingContext;
import org.lolaf.betty.api.stats.IOStats;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * Tells the application what became of each message, through its callback, its future or the listener.
 */
@Slf4j
@RequiredArgsConstructor
final class WriteCallbacks {

    private final IOSessionImpl session;
    private final IOEventsListener ioEventsListener;

    <C> void onSent(MessageSentCallback<C> messageSentCallback, C messageSendingContext,
                    ByteBuffer bufferOut, CompletableFuture<C> writeFuture, long localSendTimeInNanos) {
        long methodCallStartTimeInNanos = session.getActiveIOStats().getTimeInNanos(IOStats.Operation.IO_EVENTS_LISTENER_ON_WRITE);
        // whoever is handed the message has to walk it to read what was sent, track and restore afterwards the position and limits
        int position = bufferOut.position();
        int limit = bufferOut.limit();
        try {
            if (messageSentCallback != null) {
                messageSentCallback.onMessageWriteCallback(bufferOut, null, messageSendingContext);
            } else if (writeFuture != null) {
                writeFuture.complete(messageSendingContext);
            } else {
                ioEventsListener.onWrite(session, bufferOut);
            }
        } catch (Exception processingException) {
            log.warn("Failed to process write callback on IO session {}", session.getId(), processingException);
        }
        session.getActiveIOStats().onIOEventsListenerOnWriteCallback(session, messageSendingContext, methodCallStartTimeInNanos);
        session.getActiveIOStats().onMessageSent(session, bufferOut, messageSendingContext, localSendTimeInNanos);
        bufferOut.limit(limit).position(position);
        releaseContext(messageSendingContext);
    }

    <C> void onFailed(IOException ex, CompletableFuture<C> writeFuture, MessageSentCallback<C> messageSentCallback, C messageSendingContext,
                      ByteBuffer bufferOut) {
        try {
            if (messageSentCallback != null) {
                messageSentCallback.onMessageWriteCallback(bufferOut, ex, messageSendingContext);
            } else if (writeFuture != null) {
                writeFuture.completeExceptionally(ex);
            } else {
                ioEventsListener.onWriteFailure(session, bufferOut);
            }
        } catch (Exception processingException) {
            log.warn("Failed to process callback when processing IOException", processingException);
        }
        releaseContext(messageSendingContext);
    }

    void releaseContext(Object messageSendingContext) {
        if (messageSendingContext instanceof ReleasableMessageSendingContext) {
            try {
                ((ReleasableMessageSendingContext) messageSendingContext).release();
            } catch (Exception releaseException) {
                log.warn("Failed to release message sending context on IO session {}", session.getId(), releaseException);
            }
        }
    }
}
