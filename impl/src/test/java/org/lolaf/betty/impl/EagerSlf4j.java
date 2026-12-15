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

import org.junit.jupiter.api.extension.Extension;
import org.slf4j.LoggerFactory;

/**
 * Initializes SLF4J before test classes run in parallel: a logger another thread asks for at the end of SLF4J's
 * initialization stays a no-op for the whole JVM, so its class's log assertions fail. JUnit builds autodetected
 * extensions once, before running any class, hence the work in the constructor.
 */
public class EagerSlf4j implements Extension {

    public EagerSlf4j() {
        LoggerFactory.getILoggerFactory();
    }
}
