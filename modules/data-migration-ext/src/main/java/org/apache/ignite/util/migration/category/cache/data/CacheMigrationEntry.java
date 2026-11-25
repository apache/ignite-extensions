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

package org.apache.ignite.util.migration.category.cache.data;

import java.util.Objects;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.jetbrains.annotations.Nullable;

/** Cache entry and its optional metadata. Keys and values remain binary; its destination cache name is assigned when batched. */
public class CacheMigrationEntry {
    /** Destination cache name, set when the entry is queued for writing. */
    @Nullable
    private String cacheName;

    /** */
    private final Object key;

    /** */
    private final @Nullable Object val;

    /** Absolute expiration timestamp, or {@code null} for an eternal entry. */
    private final @Nullable Long expireTime;

    /** Original version, including the other-cluster version when present. */
    private final GridCacheVersion ver;

    /**
     * @param key Key.
     * @param val Value.
     * @param expireTime Expiration timestamp, or {@code null} for an eternal entry.
     * @param ver Source version.
     */
    public CacheMigrationEntry(Object key, @Nullable Object val, @Nullable Long expireTime, GridCacheVersion ver) {
        this(null, key, val, expireTime, ver);
    }

    /**
     * @param cacheName Destination cache name.
     * @param key Key.
     * @param val Value.
     * @param expireTime Expiration timestamp, or {@code null} for an eternal entry.
     * @param ver Source version.
     */
    public CacheMigrationEntry(
        @Nullable String cacheName,
        Object key,
        @Nullable Object val,
        @Nullable Long expireTime,
        GridCacheVersion ver
    ) {
        this.cacheName = cacheName;
        this.key = Objects.requireNonNull(key, "key");
        this.val = Objects.requireNonNull(val, "value");
        this.expireTime = expireTime;
        this.ver = ver;
    }

    /** @return Destination cache name, or {@code null} before the entry is batched. */
    @Nullable public String cacheName() {
        return cacheName;
    }

    /** Assigns the batch's destination cache name. */
    void cacheName(String cacheName) {
        this.cacheName = Objects.requireNonNull(cacheName, "cacheName");
    }

    /** @return Key. */
    public Object key() {
        return key;
    }

    /** @return Value. */
    public @Nullable Object value() {
        return val;
    }

    /** @return Absolute expiration timestamp. */
    public @Nullable Long expireTime() {
        return expireTime;
    }

    /** @return Source version. */
    public GridCacheVersion version() {
        return ver;
    }
}
