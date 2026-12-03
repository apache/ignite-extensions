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
import java.util.Map;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheExistsException;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.util.migration.MigrationCategory;
import org.apache.ignite.util.migration.IgniteIgniteMigrationConsuner;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;

/** Thick client migration endpoint. */
public class ThickClientIgniteIgniteMigrationEndpoint implements IgniteIgniteMigrationConsuner<Ignite> {
    /** */
    private final IgniteConfiguration cfg;

    /** */
    private IgniteEx ig;

    /** */
    private boolean closed;

    /** */
    private ThickClientIgniteIgniteMigrationEndpoint(IgniteConfiguration cfg) {
        this.cfg = new IgniteConfiguration(cfg);
    }

    /**
     * @param cfg Client node configuration.
     * @return Thick-client migration endpoint.
     */
    public static ThickClientIgniteIgniteMigrationEndpoint create(IgniteConfiguration cfg) {
        if (!Boolean.TRUE.equals(cfg.isClientMode()))
            throw new IgniteException("Migration requires a client-mode in IgniteConfiguration.");

        return new ThickClientIgniteIgniteMigrationEndpoint(cfg);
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
                throw new IgniteException("Direct cache entry acceptance is not supported. Use origin() for optimized writed.");

            default:
                throw new IgniteException("Destination does not accept migration category: " + category);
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
            // start it. The data transfer phase requires a running cache.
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
