/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.util.migration.category.metastorage;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Skips metastorage entries whose key matches a configured name or starts with a configured prefix.
 * Matching is case-insensitive.
 */
public final class MetastorageKeyFilter implements Predicate<String> {
    /** */
    private final Set<String> keysToSkip;

    /** */
    private final List<String> keyPrefixesToSkip;

    /**
     * @param keysToSkip Keys that skip an entry on exact match, case-insensitive.
     * @param keyPrefixesToSkip Key prefixes that skip an entry when the key starts with them, case-insensitive.
     */
    public MetastorageKeyFilter(Collection<String> keysToSkip, Collection<String> keyPrefixesToSkip) {
        this.keysToSkip = new HashSet<>(keysToSkip.size(), 1.0f);

        for (String key : keysToSkip)
            this.keysToSkip.add(key.toLowerCase(Locale.ROOT));

        this.keyPrefixesToSkip = new ArrayList<>();

        for (String prefix : keyPrefixesToSkip)
            this.keyPrefixesToSkip.add(prefix.toLowerCase(Locale.ROOT));
    }

    /** {@inheritDoc} */
    @Override public boolean test(String key) {
        String normalized = key.toLowerCase(Locale.ROOT);

        if (keysToSkip.contains(normalized))
            return true;

        for (String prefix : keyPrefixesToSkip) {
            if (normalized.startsWith(prefix))
                return true;
        }

        return false;
    }
}
