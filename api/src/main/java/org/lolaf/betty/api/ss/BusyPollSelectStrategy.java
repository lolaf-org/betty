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
package org.lolaf.betty.api.ss;

import lombok.extern.slf4j.Slf4j;
import org.lolaf.ringos.clib.CLibrary;
import org.lolaf.ringos.clib.CLibraryApi;

import java.lang.reflect.Field;
import java.nio.channels.Selector;
import java.nio.channels.spi.SelectorProvider;
import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Blocks on the selector like {@link WakeupSelectStrategy}, but before sleeping the IO thread polls the network card
 * itself, inside the kernel, instead of waiting for the card's interrupt.
 * <p>
 * Each select polls until a socket is ready, another thread wakes the selector, or the busy poll time passes. After that
 * silence the thread sleeps, waking every 10 ms for betty's periodic checks, until an interrupt brings the next packet.
 * <p>
 * Under traffic it holds a core, as busy spinning does. A worker polls one RX queue at a time, so it suits
 * {@link org.lolaf.betty.api.lb.NapIdLoadBalancer}, which gives each worker the sessions of one queue.
 * <p>
 * Needs Linux 6.9, the JDK's epoll selector, which is the default there, and
 * {@code --add-opens java.base/sun.nio.ch=ALL-UNNAMED}. Without them it logs a warning and behaves as
 * {@link WakeupSelectStrategy}.
 */
@Slf4j
public class BusyPollSelectStrategy extends WakeupSelectStrategy {

    /**
     * The busy poll time used when none is given.
     */
    public static final Duration DEFAULT_BUSY_POLL_TIME = Duration.ofMillis(50);

    private static final String EPOLL_SELECTOR_PROVIDER = "sun.nio.ch.EPollSelectorProvider";
    private static final int SELECT_TIMEOUT_MILLIS = 10;
    private static final Duration SHORTEST_BUSY_POLL_TIME = Duration.ofNanos(1_000);
    private static final Duration LONGEST_BUSY_POLL_TIME = Duration.ofNanos(Integer.MAX_VALUE * 1_000L);

    private final Duration busyPollTime;
    private final CLibrary cLibrary;
    private final AtomicBoolean warned;

    /**
     * Polls for {@link #DEFAULT_BUSY_POLL_TIME}.
     */
    public BusyPollSelectStrategy() {
        this(DEFAULT_BUSY_POLL_TIME);
    }

    /**
     * Set the time above the usual silence between two messages: once it has passed without a packet the thread sleeps,
     * and the next message pays for an interrupt and a wakeup. It also delays what betty checks between two selects, such
     * as a TLS handshake timeout, by up to that long.
     *
     * @param busyPollTime how long to poll without receiving anything, from 1 microsecond to about 35 minutes
     * @throws IllegalArgumentException if it is out of that range
     */
    public BusyPollSelectStrategy(Duration busyPollTime) {
        this(busyPollTime, CLibraryApi.get());
    }

    BusyPollSelectStrategy(Duration busyPollTime, CLibrary cLibrary) {
        super(SELECT_TIMEOUT_MILLIS);
        if (busyPollTime.compareTo(SHORTEST_BUSY_POLL_TIME) < 0 || busyPollTime.compareTo(LONGEST_BUSY_POLL_TIME) > 0) {
            throw new IllegalArgumentException("busyPollTime should be between " + SHORTEST_BUSY_POLL_TIME + " and "
                    + LONGEST_BUSY_POLL_TIME + ", not " + busyPollTime);
        }
        this.busyPollTime = busyPollTime;
        this.cLibrary = cLibrary;
        this.warned = new AtomicBoolean();
    }

    private static int epollFdOf(Selector selector) throws NoSuchFieldException, IllegalAccessException {
        Field epollFd = selector.getClass().getDeclaredField("epfd");
        epollFd.setAccessible(true);
        return epollFd.getInt(selector);
    }

    private static String whyNotEpoll(SelectorProvider provider) {
        String providerName = provider.getClass().getName();
        if (!System.getProperty("os.name").toLowerCase(Locale.ROOT).startsWith("linux")) {
            return "it needs Linux, and this is " + System.getProperty("os.name");
        }
        if (providerName.equals(EPOLL_SELECTOR_PROVIDER)) {
            return "the epoll selector of this JDK is not one betty knows how to configure";
        }
        String wrongProvider = "it needs the JDK's epoll selector, but the selector provider is " + providerName + ", ";
        if (provider == SelectorProvider.provider()) {
            return wrongProvider + "start the JVM with -Djava.nio.channels.spi.SelectorProvider=" + EPOLL_SELECTOR_PROVIDER;
        }
        return wrongProvider + "remove selectorProvider from the IOWorkersGroupSettings";
    }

    private static String openedTo() {
        Module module = BusyPollSelectStrategy.class.getModule();
        return module.isNamed() ? module.getName() : "ALL-UNNAMED";
    }

    @Override
    public Runnable wakeupAction(Selector selector) {
        enableBusyPoll(selector);
        return super.wakeupAction(selector);
    }

    private void enableBusyPoll(Selector selector) {
        int epollFd;
        try {
            epollFd = epollFdOf(selector);
        } catch (NoSuchFieldException e) {
            warnOnce(whyNotEpoll(selector.provider()));
            return;
        } catch (IllegalAccessException | RuntimeException e) {
            warnOnce("the JVM does not give access to its selector, start it with --add-opens java.base/sun.nio.ch="
                    + openedTo());
            return;
        }
        int errno = cLibrary.setEpollBusyPoll(epollFd, busyPollTime);
        if (errno == CLibrary.ENOTTY) {
            warnOnce("the kernel does not support it, it needs Linux 6.9 or later");
        } else if (errno != 0) {
            warnOnce("the kernel refused it with errno " + errno);
        } else if (cLibrary.getEpollBusyPoll(epollFd).isZero()) {
            warnOnce("the C library could not be called, see the warning logged when it was loaded");
        }
    }

    private void warnOnce(String reason) {
        if (!warned.getAndSet(true)) {
            log.warn("Kernel busy polling is off, IO threads wait for the network card's interrupts instead: {}", reason);
        }
    }
}
