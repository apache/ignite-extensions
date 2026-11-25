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

package org.apache.ignite.util.migration.endpoint;

import java.io.Serializable;
import java.util.Collections;
import java.util.Map;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheExistsException;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrExpirationInfo;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrInfo;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.util.migration.MigrationCategory;
import org.apache.ignite.util.migration.MigrationDestination;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;

/** Thick client (in-JVM) migration endpoint. */
public class ThickClientMigrationEndpoint implements MigrationDestination<Ignite> {
    /** */
    private final IgniteConfiguration cfg;

    /** */
    private IgniteEx ig;

    /** */
    private boolean closed;

    /** */
    private ThickClientMigrationEndpoint(IgniteConfiguration cfg) {
        this.cfg = new IgniteConfiguration(cfg);
    }

    /**
     * @param cfg Client node configuration.
     * @return Migration endpoint.
     */
    public static ThickClientMigrationEndpoint create(IgniteConfiguration cfg) {
        if (!Boolean.TRUE.equals(cfg.isClientMode()))
            throw new IgniteException("Migration requires a client-mode in IgniteConfiguration.");

        return new ThickClientMigrationEndpoint(cfg);
    }

    /** {@inheritDoc} */
    @Override public void accept(MigrationCategory category, Object entity) {
        if (ig == null)
            throw new IgniteException("Migration destination is not connected.");

        switch (category) {
            case BINARY_METADATA:
                if (!(entity instanceof BinaryMetadata metadata))
                    throw new IgniteException("Expected BinaryMetadata for migration category: " + category);

                ig.context().cacheObjects().binaryContext().updateMetadata(metadata.typeId(), metadata, false);

                return;

            case TYPE_MAPPING:
                if (!(entity instanceof TypeMappingMigrationEntity mapping))
                    throw new IgniteException("Expected MigrationTypeMapping for migration category: " + category);

                ig.context().cacheObjects().binaryContext().registerUserClassName(
                    mapping.typeId(),
                    mapping.typeName(),
                    false,
                    false,
                    mapping.platformId()
                );

                return;

            case CACHE_CONFIGURATION:
                if (!(entity instanceof CacheConfigurationMigrationEntity))
                    throw new IgniteException("Expected CacheConfigurationMigration for migration category: " + category);

                acceptCacheConfiguration((CacheConfigurationMigrationEntity)entity);

                return;

            case METASTORAGE_ENTRY:
                if (!(entity instanceof Map.Entry<?, ?> entry))
                    throw new IgniteException("Expected Map.Entry for migration category: " + category);

                if (!(entry.getKey() instanceof String) || !(entry.getValue() instanceof Serializable))
                    throw new IgniteException("Expected a string key and serializable value for migration category: " + category);

                try {
                    ig.context().distributedMetastorage().write((String)entry.getKey(), (Serializable)entry.getValue());
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteException("Failed to write metastorage entry [key=" + entry.getKey() + "].", e);
                }

                return;

            case CACHE_ENTRY:
                if (!(entity instanceof CacheMigrationEntry))
                    throw new IgniteException("Expected CacheMigrationEntry for migration category: " + category);

                acceptCacheEntry((CacheMigrationEntry)entity);

                return;

            default:
                throw new IgniteException("Destination does not accept migration category: " + category);
        }
    }

    /** Writes one cache entry through the thick-client cache API. */
    private void acceptCacheEntry(CacheMigrationEntry entry) {
        String name = entry.cacheName();

        if (name == null)
            throw new IgniteException("Cache migration entry is missing its destination cache name.");

        try {
            ig.context().cache().getOrStartCache(name);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to start destination cache [cache='" + name + "'].", e);
        }

        IgniteInternalCache<Object, Object> cache = ig.cachex(name);

        if (cache == null)
            throw new IgniteException("Destination cache does not exist [cache='" + name + "'].");

        cache = cache.keepBinary().withSkipStore();

        GridCacheContext<Object, Object> ctx = cache.context();
        Long expireTime = entry.expireTime();

        if (expireTime != null && expireTime > 0 && expireTime <= System.currentTimeMillis())
            return;

        GridCacheVersion ver = entry.version();

        if (ver == null && expireTime == null) {
            try {
                cache.put(entry.key(), entry.value());
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to write migrated cache entry [cache='" + name + "'].", e);
            }

            return;
        }

        if (ver != null && !ctx.conflictNeedResolve()) {
            throw new IgniteException("Conflict resolution must be configured on the destination servers and client " +
                "node to preserve conflict versions [cache='" + name + "'].");
        }

        if (ver == null)
            ver = ctx.versions().next(ctx.affinity().affinityTopologyVersion().topologyVersion());

        ver = ver.conflictVersion();

        KeyCacheObject key = ctx.toCacheKeyObject(entry.key());

        GridCacheDrInfo val = expireTime == null || expireTime == 0
            ? new GridCacheDrInfo(ctx.toCacheObject(entry.value()), ver)
            : new GridCacheDrExpirationInfo(ctx.toCacheObject(entry.value()), ver, 0, expireTime);

        try {
            cache.putAllConflict(Collections.singletonMap(key, val));
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to write migrated cache entry [cache='" + name + "'].", e);
        }
    }

    /** Creates a cache on the destination. */
    private void acceptCacheConfiguration(CacheConfigurationMigrationEntity cache) {
        if (ig == null)
            throw new IgniteException("Migration destination is not connected.");

        String name = cache.configuration().getName();

        try {
            boolean created = ig.context().cache().dynamicStartCache(
                cache.configuration(),
                name,
                null,
                cache.type(),
                cache.sql(),
                false,
                true,
                true
            ).get();

            if (!created && !cache.createCacheIfNotExists())
                throw new CacheExistsException("Destination cache already exists [cache='" + name + "'].");

            // dynamicStartCache only registers a client reference for an existing cache and does not
            // start it; the data transfer phase requires a running cache.
            if (!created)
                ig.context().cache().getOrStartCache(name);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to prepare destination cache [cache='" + name + "'].", e);
        }
    }

    /** {@inheritDoc} */
    @Override public Ignite origin() {
        return ig;
    }

    /** {@inheritDoc} */
    @Override public synchronized void connect() {
        if (closed)
            throw new IgniteException("Migration client node is already closed.");

        if (ig == null) {
            ig = (IgniteEx)Ignition.start(cfg);

            if (!ig.cluster().state().active())
                throw new IgniteException("Migration requires an active cluster.");
        }

    }

    /** {@inheritDoc} */
    @Override public synchronized void close() {
        if (!closed) {
            closed = true;

            if (ig != null)
                ig.close();
        }
    }
}
