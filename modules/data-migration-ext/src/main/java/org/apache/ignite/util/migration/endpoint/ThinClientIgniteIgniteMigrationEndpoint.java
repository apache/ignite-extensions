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

import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheExistsException;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.internal.client.thin.ClientBinary;
import org.apache.ignite.util.migration.MigrationCategory;
import org.apache.ignite.util.migration.IgniteIgniteMigrationConsuner;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.configuration.ThinClientCacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;

import static org.apache.ignite.internal.MarshallerPlatformIds.JAVA_ID;

/** Thin-client migration endpoint. */
public class ThinClientIgniteIgniteMigrationEndpoint implements IgniteIgniteMigrationConsuner<IgniteClient> {
    /** Client configuration. */
    private final ClientConfiguration cfg;

    /** Connected client. */
    private IgniteClient client;

    /** Whether this endpoint has been closed. */
    private boolean closed;

    /**
     * @param cfg Thin-client configuration.
     */
    private ThinClientIgniteIgniteMigrationEndpoint(ClientConfiguration cfg) {
        this.cfg = cfg;
    }

    /**
     * @param cfg Thin-client configuration.
     * @return Thin-client migration endpoint.
     */
    public static ThinClientIgniteIgniteMigrationEndpoint create(ClientConfiguration cfg) {
        if (cfg == null)
            throw new IllegalArgumentException("Client configuration must not be null.");

        return new ThinClientIgniteIgniteMigrationEndpoint(cfg);
    }

    /** {@inheritDoc} */
    @Override public void accept(MigrationCategory category, Object entity) {
        if (client == null)
            throw new IgniteException("Migration destination is not connected.");

        Object binary = client.binary();

        if (!(binary instanceof ClientBinary))
            throw new IgniteException("Thin client does not expose its binary metadata handler.");

        switch (category) {
            case BINARY_METADATA:
                if (!(entity instanceof BinaryMetadata))
                    throw new IgniteException("Expected BinaryMetadata for migration category: " + category);

                BinaryMetadata metadata = (BinaryMetadata)entity;

                ((ClientBinary)binary).binaryContext().updateMetadata(metadata.typeId(), metadata, false);

                return;

            case TYPE_MAPPING:
                if (!(entity instanceof TypeMappingMigrationEntity))
                    throw new IgniteException("Expected MigrationTypeMapping for migration category: " + category);

                TypeMappingMigrationEntity mapping = (TypeMappingMigrationEntity)entity;

                if (mapping.platformId() != JAVA_ID) {
                    cfg.getLogger().warning("Thin client cannot register a non-Java platform mapping, leaving it unmapped " +
                        "[platformId=" + mapping.platformId() + ", typeName='" + mapping.typeName() + "'].");

                    return;
                }

                ((ClientBinary)binary).binaryContext().registerUserClassName(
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

            case CACHE_ENTRY:
                throw new IgniteException("Direct cache entry acceptance is not supported. " +
                    "Use origin() for optimized batch writes.");

            default:
                throw new IgniteException("Destination does not accept migration category: " + category);
        }
    }

    /** Creates a cache on the destination through the thin-client API. */
    private void acceptCacheConfiguration(CacheConfigurationMigrationEntity cache) {
        if (client == null)
            throw new IgniteException("Migration destination is not connected.");

        String name = cache.configuration().getName();
        boolean exists = client.cacheNames().contains(name);

        if (exists && !cache.createCacheIfNotExists())
            throw new CacheExistsException("Destination cache already exists [cache='" + name + "'].");

        if (exists)
            return;

        if (cache.configuration().getAffinity() != null && !(cache.configuration().getAffinity() instanceof RendezvousAffinityFunction)) {
            cfg.getLogger().warning("Thin destination cannot represent the cache's custom affinity, " +
                "using default rendezvous affinity [cache='" + name + "'].");
        }

        ClientCacheConfiguration clientCfg = ThinClientCacheConfigurationsTransferrer.toClientCacheConfiguration(cache.configuration());

        try {
            if (cache.createCacheIfNotExists())
                client.getOrCreateCache(clientCfg);
            else
                client.createCache(clientCfg);
        }
        catch (RuntimeException e) {
            throw new IgniteException("Failed to create destination cache through the thin client [cache='" + name + "'].", e);
        }
    }

    /** {@inheritDoc} */
    @Override public boolean supports(MigrationCategory category) {
        if (category == MigrationCategory.METASTORAGE_ENTRY)
            return false;

        return IgniteIgniteMigrationConsuner.super.supports(category);
    }

    /** {@inheritDoc} */
    @Override public IgniteClient origin() {
        return client;
    }

    /** {@inheritDoc} */
    @Override public synchronized void connect() {
        if (closed)
            throw new IgniteException("Migration thin client is already closed.");

        if (client == null) {
            client = Ignition.startClient(cfg);

            if (!client.cluster().state().active())
                throw new IgniteException("Migration requires an active cluster.");
        }
    }

    /** {@inheritDoc} */
    @Override public synchronized void close() {
        if (!closed) {
            closed = true;

            if (client != null)
                client.close();
        }
    }
}
