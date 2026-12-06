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

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ExponentialMovingAverageTest {

    @Test
    void takesItsFirstValueAsItIsThenWeighsTheNextOnes() {
        ExponentialMovingAverage average = new ExponentialMovingAverage(0.5);

        assertThat(average.update(10)).isEqualTo(10);
        assertThat(average.update(20)).isEqualTo(15);
        assertThat(average.getEma()).isEqualTo(15);
    }

    @Test
    void weighsAValueByTwoOverItsPeriodPlusOne() {
        ExponentialMovingAverage average = ExponentialMovingAverage.fromPeriod(3);
        average.update(10);

        assertThat(average.update(20)).isEqualTo(15);
    }

    @Test
    void takesItsPeriodFromHowManyUpdatesFitTheTimeWindow() {
        ExponentialMovingAverage average = ExponentialMovingAverage.fromTimeWindow(Duration.ofSeconds(3), Duration.ofSeconds(1));
        average.update(10);

        assertThat(average.update(20)).isEqualTo(15);
    }

    @Test
    void startsOverOnceReset() {
        ExponentialMovingAverage average = new ExponentialMovingAverage(0.5);
        average.update(10);

        average.reset();

        assertThat(average.getEma()).isZero();
        assertThat(average.update(40)).isEqualTo(40);
    }

    @Test
    void refusesAWeightOrAPeriodThatAveragesNothing() {
        assertThatIllegalArgumentException().isThrownBy(() -> new ExponentialMovingAverage(0));
        assertThatIllegalArgumentException().isThrownBy(() -> new ExponentialMovingAverage(1.1));
        assertThatIllegalArgumentException().isThrownBy(() -> ExponentialMovingAverage.fromPeriod(0));
        assertThatIllegalArgumentException().isThrownBy(
                () -> ExponentialMovingAverage.fromTimeWindow(Duration.ofSeconds(1), Duration.ofSeconds(2)));
    }
}
