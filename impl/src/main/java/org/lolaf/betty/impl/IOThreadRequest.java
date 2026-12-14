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

import lombok.ToString;
import org.lolaf.betty.api.io.IOWriter.ByteBufferBuilder;
import org.lolaf.betty.api.io.IOWriter.MessageSentCallback;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

/**
 * A slot of a session's queue: a message, a message to build, or a task.
 */
@ToString(callSuper = true)
final class IOThreadRequest {
    ByteBuffer byteBuffer;
    ByteBufferBuilder byteBufferBuilder;
    MessageSentCallback messageSentCallback;
    Object messageSendingContext;
    boolean ioBufferPoolByteBuffer;
    long localSendTimeInNanos;
    int watermarkEnqueuedBytes;
    CompletableFuture writeFuture;
    Runnable task;
    BiConsumer<Runnable, Exception> taskCallback;

    IOThreadRequest(int index) {
        // nothing to do
    }

    void translate(ByteBuffer byteBuffer, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
        this.localSendTimeInNanos = localSendTimeInNanos;
        this.byteBuffer = byteBuffer;
        this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
    }

    void translate(ByteBuffer byteBuffer, CompletableFuture<?> writeFuture, Object messageSendingContext, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
        this.localSendTimeInNanos = localSendTimeInNanos;
        this.byteBuffer = byteBuffer;
        this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
        this.messageSendingContext = messageSendingContext;
        this.writeFuture = writeFuture;
    }

    void translate(ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, Boolean ioBufferPoolByteBuffer, long localSendTimeInNanos) {
        this.localSendTimeInNanos = localSendTimeInNanos;
        this.byteBuffer = byteBuffer;
        this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
        this.messageSendingContext = messageSendingContext;
        this.messageSentCallback = messageSentCallback;
    }

    void translate(ByteBuffer byteBuffer, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, boolean ioBufferPoolByteBuffer, CompletableFuture writeFuture, long localSendTimeInNanos, int watermarkEnqueuedBytes) {
        this.localSendTimeInNanos = localSendTimeInNanos;
        this.byteBuffer = byteBuffer;
        this.ioBufferPoolByteBuffer = ioBufferPoolByteBuffer;
        this.writeFuture = writeFuture;
        this.messageSendingContext = messageSendingContext;
        this.messageSentCallback = messageSentCallback;
        this.watermarkEnqueuedBytes = watermarkEnqueuedBytes;
    }

    void translate(ByteBufferBuilder byteBufferBuilder, MessageSentCallback<?> messageSentCallback, Object messageSendingContext, long localSendTimeInNanos) {
        this.localSendTimeInNanos = localSendTimeInNanos;
        this.byteBufferBuilder = byteBufferBuilder;
        this.messageSendingContext = messageSendingContext;
        this.messageSentCallback = messageSentCallback;
    }

    void translate(Runnable task, BiConsumer<Runnable, Exception> taskCallback) {
        this.task = task;
        this.taskCallback = taskCallback;
    }

    boolean isIOWriteOperation() {
        return this.byteBuffer != null;
    }

    boolean isIOWriteOperationWithByteBufferBuilder() {
        return this.byteBufferBuilder != null;
    }

    boolean isTask() {
        return this.task != null;
    }

    void cleanRegularIOWriteOperation() {
        this.byteBuffer = null;
        this.messageSentCallback = null;
        this.messageSendingContext = null;
        this.writeFuture = null;
    }

    void cleanByteBufferBuilderIOWriteOperation() {
        this.byteBufferBuilder = null;
        this.messageSentCallback = null;
        this.messageSendingContext = null;
    }

    void cleanIOThreadTask() {
        this.task = null;
        this.taskCallback = null;
    }

    void transferFromPoll(IOThreadRequest other) {
        if (other.byteBuffer != null) {
            this.byteBuffer = other.byteBuffer;
            this.ioBufferPoolByteBuffer = other.ioBufferPoolByteBuffer;
            this.localSendTimeInNanos = other.localSendTimeInNanos;
            this.watermarkEnqueuedBytes = other.watermarkEnqueuedBytes;
            this.messageSentCallback = other.messageSentCallback;
            this.messageSendingContext = other.messageSendingContext;
            this.writeFuture = other.writeFuture;
            other.cleanRegularIOWriteOperation();
        } else if (other.byteBufferBuilder != null) {
            this.byteBufferBuilder = other.byteBufferBuilder;
            this.localSendTimeInNanos = other.localSendTimeInNanos;
            this.messageSentCallback = other.messageSentCallback;
            this.messageSendingContext = other.messageSendingContext;
            other.cleanByteBufferBuilderIOWriteOperation();
        } else if (other.task != null) {
            this.task = other.task;
            this.taskCallback = other.taskCallback;
            other.cleanIOThreadTask();
        } else {
            throw new IllegalStateException("Should never have happened, we have a concurrency bug " + this);
        }
    }
}
