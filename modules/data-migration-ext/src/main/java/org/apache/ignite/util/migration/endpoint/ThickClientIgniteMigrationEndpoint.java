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
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;

/** Thick client migration endpoint. */
public class ThickClientIgniteMigrationEndpoint implements IgniteMigrationConsumer<Ignite> {
    /** */
    private final IgniteConfiguration cfg;

    /** */
    private IgniteEx ig;

    /** */
    private boolean closed;

    /** */
    private ThickClientIgniteMigrationEndpoint(IgniteConfiguration cfg) {
        this.cfg = new IgniteConfiguration(cfg);
    }

    /**
     * @param cfg Client node configuration.
     * @return Thick-client migration endpoint.
     */
    public static ThickClientIgniteMigrationEndpoint create(IgniteConfiguration cfg) {
        if (!Boolean.TRUE.equals(cfg.isClientMode()))
            throw new IgniteException("Migration requires a client-mode in IgniteConfiguration.");

        return new ThickClientIgniteMigrationEndpoint(cfg);
    }

    /** {@inheritDoc} */
    @Override public void accept(IgniteMigrationCategory category, Object entity) {
        if (ig == null)
            throw new IgniteException("Migration destination is not connected.");

        switch (category) {
            case BINARY_METADATA:
                if (!(entity instanceof BinaryMetadata metadata))
                    throw typeMismatch("migration category " + category, BinaryMetadata.class, entity);

                ig.context().cacheObjects().binaryContext().updateMetadata(metadata.typeId(), metadata, false);

                return;

            case TYPE_MAPPING:
                if (!(entity instanceof TypeMappingMigrationEntity mapping))
                    throw typeMismatch("migration category " + category, TypeMappingMigrationEntity.class, entity);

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
                    throw typeMismatch("migration category " + category, CacheConfigurationMigrationEntity.class,
                        entity);

                acceptCacheConfiguration((CacheConfigurationMigrationEntity)entity);

                return;

            case METASTORAGE_ENTRY:
                if (!(entity instanceof Map.Entry<?, ?> entry))
                    throw typeMismatch("migration category " + category, Map.Entry.class, entity);

                if (!(entry.getKey() instanceof String))
                    throw typeMismatch("metastorage entry key", String.class, entry.getKey());

                if (!(entry.getValue() instanceof Serializable))
                    throw typeMismatch("metastorage entry value", Serializable.class, entry.getValue());

                try {
                    ig.context().distributedMetastorage().write((String)entry.getKey(), (Serializable)entry.getValue());
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteException("Failed to write metastorage entry [key=" + entry.getKey() + "].", e);
                }

                return;

            case CACHE_ENTRY:
                throw new IgniteException("Direct cache entry acceptance is not supported. Use origin() for optimized writes.");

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
            if (!created) {
                if (ig.log().isInfoEnabled())
                    ig.log().info("Using existing destination cache; its configuration is unchanged [cache='" + name + "'].");

                ig.context().cache().getOrStartCache(name);
            }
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

    /** Creates a type-mismatch exception with the expected and actual classes. */
    private static IgniteException typeMismatch(String subject, Class<?> expected, Object actual) {
        return new IgniteException("Unexpected type for " + subject + " [expected=" + expected.getName() +
            ", actual=" + (actual == null ? "null" : actual.getClass().getName()) + "].");
    }
}
