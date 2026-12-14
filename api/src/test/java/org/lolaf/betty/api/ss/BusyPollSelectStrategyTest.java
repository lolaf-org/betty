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

import com.github.valfirst.slf4jtest.LoggingEvent;
import com.github.valfirst.slf4jtest.TestLogger;
import com.github.valfirst.slf4jtest.TestLoggerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.parallel.Isolated;
import org.lolaf.ringos.clib.CLibrary;
import org.lolaf.ringos.clib.CLibraryApi;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.channels.Selector;
import java.nio.channels.spi.SelectorProvider;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@EnabledOnOs(OS.LINUX)
@Isolated("a warning is missed while another class is still starting SLF4J")
class BusyPollSelectStrategyTest {

    private static final Duration BUSY_POLL_TIME = Duration.ofMillis(20);

    private final TestLogger logger = TestLoggerFactory.getTestLogger(BusyPollSelectStrategy.class);
    private Selector selector;

    private static int epollFdOf(Selector selector) throws ReflectiveOperationException {
        Field epollFd = selector.getClass().getDeclaredField("epfd");
        epollFd.setAccessible(true);
        return epollFd.getInt(selector);
    }

    @BeforeEach
    void openSelector() throws IOException {
        logger.clearAll();
        selector = Selector.open();
    }

    @AfterEach
    void closeSelector() throws IOException {
        selector.close();
    }

    private void usePollSelector() throws Exception {
        selector.close();
        selector = ((SelectorProvider) Class.forName("sun.nio.ch.PollSelectorProvider")
                .getDeclaredConstructor().newInstance()).openSelector();
    }

    private List<String> warnings() {
        return logger.getAllLoggingEvents().stream().map(LoggingEvent::getFormattedMessage).collect(Collectors.toList());
    }

    private void assertWorksAsWakeupStrategy(BusyPollSelectStrategy strategy) throws IOException {
        strategy.wakeupAction(selector).run();

        assertThat(strategy.select(selector, key -> { })).isZero();
    }

    private CLibrary cLibraryAnswering(int errno) {
        CLibrary cLibrary = mock(CLibrary.class);
        when(cLibrary.setEpollBusyPoll(anyInt(), any())).thenReturn(errno);
        when(cLibrary.getEpollBusyPoll(anyInt())).thenReturn(Duration.ZERO);
        return cLibrary;
    }

    @Test
    void turnsBusyPollingOnForTheSelector() throws Exception {
        int epollFd = epollFdOf(selector);
        assumeTrue(CLibraryApi.get().setEpollBusyPoll(epollFd, Duration.ZERO) == 0, "needs Linux 6.9");

        new BusyPollSelectStrategy(BUSY_POLL_TIME).wakeupAction(selector);

        assertThat(CLibraryApi.get().getEpollBusyPoll(epollFd)).isEqualTo(BUSY_POLL_TIME);
        assertThat(warnings()).isEmpty();
    }

    @Test
    void rejectsATimeTheKernelCannotTake() {
        assertThatIllegalArgumentException().isThrownBy(() -> new BusyPollSelectStrategy(Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> new BusyPollSelectStrategy(Duration.ofNanos(999)));
        assertThatIllegalArgumentException().isThrownBy(() -> new BusyPollSelectStrategy(Duration.ofHours(1)));
    }

    @Test
    void warnsOnceAndWaitsNormallyOnAnOldKernel() throws IOException {
        BusyPollSelectStrategy strategy = new BusyPollSelectStrategy(BUSY_POLL_TIME, cLibraryAnswering(CLibrary.ENOTTY));

        assertWorksAsWakeupStrategy(strategy);
        assertWorksAsWakeupStrategy(strategy);

        assertThat(warnings()).singleElement().asString().contains("Linux 6.9");
    }

    @Test
    void warnsAndWaitsNormallyWhenTheKernelRefuses() throws IOException {
        assertWorksAsWakeupStrategy(new BusyPollSelectStrategy(BUSY_POLL_TIME, cLibraryAnswering(CLibrary.EPERM)));

        assertThat(warnings()).singleElement().asString().contains("errno 1");
    }

    @Test
    void warnsAndWaitsNormallyWithoutTheCLibrary() throws IOException {
        assertWorksAsWakeupStrategy(new BusyPollSelectStrategy(BUSY_POLL_TIME, new CLibrary() {
        }));

        assertThat(warnings()).singleElement().asString().contains("C library could not be called");
    }

    @Test
    void tellsToRemoveTheProviderSetOnTheGroupWhenItIsNotEpoll() throws Exception {
        usePollSelector();

        assertWorksAsWakeupStrategy(new BusyPollSelectStrategy(BUSY_POLL_TIME));

        assertThat(warnings()).singleElement().asString()
                .contains("sun.nio.ch.PollSelectorProvider", "remove selectorProvider from the IOWorkersGroupSettings");
    }

    @Test
    void tellsToStartTheJvmWithEpollWhenItsDefaultProviderIsNot() throws Exception {
        usePollSelector();
        SelectorProvider pollProvider = selector.provider();

        try (MockedStatic<SelectorProvider> jvmDefault = mockStatic(SelectorProvider.class)) {
            jvmDefault.when(SelectorProvider::provider).thenReturn(pollProvider);
            new BusyPollSelectStrategy(BUSY_POLL_TIME).wakeupAction(selector);
        }

        assertThat(warnings()).singleElement().asString().contains("sun.nio.ch.PollSelectorProvider",
                "-Djava.nio.channels.spi.SelectorProvider=sun.nio.ch.EPollSelectorProvider");
    }

    @Test
    void doesNotBlameTheProviderWhenItIsAlreadyEpoll() {
        Selector unknownEpollSelector = mock(Selector.class);
        when(unknownEpollSelector.provider()).thenReturn(selector.provider());

        new BusyPollSelectStrategy(BUSY_POLL_TIME).wakeupAction(unknownEpollSelector);

        assertThat(warnings()).singleElement().asString().contains("epoll selector of this JDK");
    }
}
