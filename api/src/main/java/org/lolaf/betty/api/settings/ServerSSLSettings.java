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
package org.lolaf.betty.api.settings;

import lombok.Getter;
import lombok.experimental.SuperBuilder;

/**
 * TLS for accepted sessions, adding to {@link SSLSettings} the two questions only a server has to answer about
 * client certificates.
 */
@Getter
@SuperBuilder(toBuilder = true)
public class ServerSSLSettings extends SSLSettings {

    /**
     * Requires a certificate from the client: without one the TLS handshake fails. Takes precedence over
     * {@link #wantClientAuth}.
     */
    private final boolean needClientAuth;
    /**
     * Asks the client for a certificate, and accepts it without one.
     */
    private final boolean wantClientAuth;

}