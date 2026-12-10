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
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Metastorage migration settings. */
public class MetastorageMigrationConfiguration {
    /** */
    private final List<MetastorageKeyFilter> filters = new ArrayList<>();

    /** Additional exact keys selected for transfer; {@code *} selects all keys. */
    private final List<String> includedKeys = new ArrayList<>();

    /** Additional key prefixes selected for transfer. */
    private final List<String> includedPrefixes = new ArrayList<>();

    /** @return Additional exact keys selected for transfer. */
    public List<String> includedKeys() {
        return Collections.unmodifiableList(includedKeys);
    }

    /** @param keys Additional exact keys selected for transfer; {@code *} selects all keys. */
    public void setIncludedKeys(List<String> keys) {
        replace(includedKeys, keys);
    }

    /** @return Additional key prefixes selected for transfer. */
    public List<String> includedPrefixes() {
        return Collections.unmodifiableList(includedPrefixes);
    }

    /** @param prefixes Additional nonempty key prefixes selected for transfer. */
    public void setIncludedPrefixes(List<String> prefixes) {
        replace(includedPrefixes, prefixes);
    }

    /** Replaces selected keys or prefixes. */
    private static void replace(List<String> target, List<String> vals) {
        List<String> checked = new ArrayList<>();

        for (String val : vals) {
            if (val == null || val.isEmpty())
                throw new IllegalArgumentException("Metastorage keys and prefixes must not be empty.");

            checked.add(val);
        }

        target.clear();
        target.addAll(checked);
    }

    /**
     * Adds a records filter.
     *
     * @param filter Key filter to apply.
     * @return {@code this} for chaining.
     */
    public MetastorageMigrationConfiguration filter(MetastorageKeyFilter filter) {
        filters.add(Objects.requireNonNull(filter));

        return this;
    }

    /** @return Record filters. */
    public List<MetastorageKeyFilter> filters() {
        return Collections.unmodifiableList(filters);
    }

    /** @param filters Records filters. */
    public void setFilters(List<MetastorageKeyFilter> filters) {
        this.filters.clear();

        for (MetastorageKeyFilter f : filters)
            this.filters.add(Objects.requireNonNull(f));
    }
}
