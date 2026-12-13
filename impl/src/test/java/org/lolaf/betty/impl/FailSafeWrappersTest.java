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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.lolaf.betty.api.io.IOEventsListener;
import org.lolaf.betty.api.io.IOSession;
import org.lolaf.betty.api.settings.IOSettings;
import org.lolaf.betty.api.stats.IOStats;
import org.lolaf.betty.api.stats.IOWorkerStats;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Comparator;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Every method of the wrapped interfaces, found by reflection: a wrapper that does not override one falls back to the
 * interface's default, and the application's own method is silently never called.
 */
class FailSafeWrappersTest {

    private static final InetSocketAddress PEER = InetSocketAddress.createUnresolved("peer", 9000);

    static Stream<Method> listenerMethods() {
        return methodsOf(IOEventsListener.class);
    }

    static Stream<Method> guardedListenerMethods() {
        return listenerMethods().filter(method -> !method.getName().equals("onTask"));
    }

    static Stream<Method> statsMethods() {
        return methodsOf(IOStats.class);
    }

    static Stream<Method> guardedStatsMethods() {
        return statsMethods().filter(method -> method.getReturnType() == void.class);
    }

    static Stream<Method> workerStatsMethods() {
        return methodsOf(IOWorkerStats.class);
    }

    static Stream<Method> guardedWorkerStatsMethods() {
        return workerStatsMethods().filter(method -> method.getReturnType() == void.class);
    }

    private static Stream<Method> methodsOf(Class<?> type) {
        return Arrays.stream(type.getMethods())
                .filter(method -> !Modifier.isStatic(method.getModifiers()))
                .sorted(Comparator.comparing(Method::getName));
    }

    @ParameterizedTest
    @MethodSource("listenerMethods")
    void aFailSafeListenerPassesEveryCallOnWithItsArguments(Method method) throws Throwable {
        IOEventsListener application = mock(IOEventsListener.class);
        Object[] arguments = argumentsFor(method);

        call(method, new FailSafeIOEventsListener(application), arguments);

        call(method, verify(application), arguments);
    }

    @ParameterizedTest
    @MethodSource("guardedListenerMethods")
    void aFailSafeListenerKeepsAThrowingListenerFromTheIOThread(Method method) {
        IOEventsListener failSafe = new FailSafeIOEventsListener(throwing(IOEventsListener.class));

        assertThatCode(() -> call(method, failSafe, argumentsFor(method))).doesNotThrowAnyException();
    }

    @Test
    void aFailSafeListenerAnswersForAListenerThatThrows() {
        IOEventsListener failSafe = new FailSafeIOEventsListener(throwing(IOEventsListener.class));
        IOSettings defaultSettings = IOSettings.builder().build();

        assertThat(failSafe.getIOSettings(PEER, defaultSettings)).isSameAs(defaultSettings);
        assertThat(failSafe.isReadyToConnect(PEER)).isTrue();
    }

    /**
     * Not swallowed: the session reports a task that fails to the task's callback.
     */
    @Test
    void aFailSafeListenerLeavesAFailedTaskToItsCaller() {
        IOEventsListener failSafe = new FailSafeIOEventsListener(throwing(IOEventsListener.class));

        assertThatThrownBy(() -> failSafe.onTask(mock(IOSession.class), () -> {
        }, null)).isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @MethodSource("statsMethods")
    void failSafeStatsPassEveryCallOnWithItsArguments(Method method) throws Throwable {
        IOStats application = mock(IOStats.class);
        Object[] arguments = argumentsFor(method);

        call(method, new FailSafeIOStats(application), arguments);

        call(method, verify(application), arguments);
    }

    @ParameterizedTest
    @MethodSource("guardedStatsMethods")
    void failSafeStatsKeepAThrowingCallbackFromTheIOThread(Method method) {
        IOStats failSafe = new FailSafeIOStats(throwing(IOStats.class));

        assertThatCode(() -> call(method, failSafe, argumentsFor(method))).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @MethodSource("workerStatsMethods")
    void failSafeWorkerStatsPassEveryCallOnWithItsArguments(Method method) throws Throwable {
        IOWorkerStats application = mock(IOWorkerStats.class);
        Object[] arguments = argumentsFor(method);

        call(method, new FailSafeIOWorkerStats(application), arguments);

        call(method, verify(application), arguments);
    }

    @ParameterizedTest
    @MethodSource("guardedWorkerStatsMethods")
    void failSafeWorkerStatsKeepAThrowingCallbackFromTheCollection(Method method) {
        IOWorkerStats failSafe = new FailSafeIOWorkerStats(throwing(IOWorkerStats.class));

        assertThatCode(() -> call(method, failSafe, argumentsFor(method))).doesNotThrowAnyException();
    }

    private static <T> T throwing(Class<T> type) {
        return mock(type, invocation -> {
            throw new IllegalStateException("a broken " + type.getSimpleName());
        });
    }

    private static void call(Method method, Object target, Object[] arguments) throws Throwable {
        try {
            method.invoke(target, arguments);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /**
     * Distinct values per position, so a wrapper passing arguments in the wrong order fails.
     */
    private static Object[] argumentsFor(Method method) throws Exception {
        Class<?>[] types = method.getParameterTypes();
        Object[] arguments = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            arguments[i] = valueOf(types[i], i);
        }
        return arguments;
    }

    private static Object valueOf(Class<?> type, int position) throws Exception {
        if (type == long.class) {
            return 100L + position;
        }
        if (type == int.class) {
            return 10 + position;
        }
        if (type == boolean.class) {
            return true;
        }
        if (type.isEnum()) {
            Object[] constants = type.getEnumConstants();
            return constants[constants.length - 1];
        }
        if (type.isArray()) {
            return Array.newInstance(type.getComponentType(), 0);
        }
        if (type == InetSocketAddress.class) {
            return PEER;
        }
        if (type == ByteBuffer.class) {
            return ByteBuffer.allocate(8);
        }
        if (type == Object.class) {
            return "context";
        }
        if (Throwable.class.isAssignableFrom(type)) {
            return type.getConstructor(String.class).newInstance("a failure");
        }
        return mock(type);
    }
}
