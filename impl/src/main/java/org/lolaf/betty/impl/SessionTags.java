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

import org.lolaf.betty.api.io.IOSessionTag;

import java.util.HashSet;
import java.util.Set;

final class SessionTags {

    private final Set<IOSessionTag> tags;
    private IOSessionTag[] tagsArray;

    SessionTags() {
        this.tags = new HashSet<>();
        this.tagsArray = new IOSessionTag[0];
    }

    void add(IOSessionTag tag) {
        tags.add(tag);
        generateTagsArray();
    }

    void remove(IOSessionTag tag) {
        tags.remove(tag);
        generateTagsArray();
    }

    private void generateTagsArray() {
        tagsArray = tags.toArray(new IOSessionTag[0]);
    }

    boolean matches(IOSessionTag tag) {
        IOSessionTag[] localTags = tagsArray;
        for (IOSessionTag localTag : localTags) {
            if (localTag.equals(tag)) {
                return true;
            }
        }
        return false;
    }

    boolean matchesAll(IOSessionTag... searched) {
        IOSessionTag[] localTags = tagsArray;
        if (localTags.length < searched.length) {
            return false;
        }
        for (IOSessionTag tag : searched) {
            boolean match = false;
            for (IOSessionTag localTag : localTags) {
                if (localTag.equals(tag)) {
                    match = true;
                    break;
                }
            }
            if (!match) {
                return false;
            }
        }
        return true;
    }

    void clear() {
        tags.clear();
        generateTagsArray();
    }
}
