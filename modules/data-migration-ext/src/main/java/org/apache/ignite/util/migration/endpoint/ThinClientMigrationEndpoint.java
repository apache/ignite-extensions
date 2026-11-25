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

import java.util.Collections;
import java.util.concurrent.TimeUnit;
import javax.cache.expiry.Duration;
import javax.cache.expiry.ModifiedExpiryPolicy;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.CacheExistsException;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.internal.client.thin.ClientBinary;
import org.apache.ignite.internal.client.thin.TcpClientCache;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.util.typedef.T3;
import org.apache.ignite.util.migration.MigrationCategory;
import org.apache.ignite.util.migration.MigrationDestination;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.configuration.ThinClientCacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;

import static org.apache.ignite.internal.MarshallerPlatformIds.JAVA_ID;

/** Thin-client migration endpoint. */
public class ThinClientMigrationEndpoint implements MigrationDestination {
    /** Client configuration. */
    private final ClientConfiguration cfg;

    /** Connected client. */
    private IgniteClient client;

    /** Whether this endpoint has been closed. */
    private boolean closed;

    /**
     * @param cfg Thin-client configuration.
     */
    private ThinClientMigrationEndpoint(ClientConfiguration cfg) {
        this.cfg = cfg;
    }

    /**
     * @param cfg Thin-client configuration.
     * @return Migration endpoint.
     */
    public static ThinClientMigrationEndpoint create(ClientConfiguration cfg) {
        if (cfg == null)
            throw new IllegalArgumentException("Client configuration must not be null.");

        return new ThinClientMigrationEndpoint(cfg);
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
                if (!(entity instanceof CacheMigrationEntry))
                    throw new IgniteException("Expected CacheMigrationEntry for migration category: " + category);

                acceptCacheEntry((CacheMigrationEntry)entity);

                return;

            default:
                throw new IgniteException("Destination does not accept migration category: " + category);
        }
    }

    /** Writes one cache entry through the thin-client cache API. */
    @SuppressWarnings("unchecked")
    private void acceptCacheEntry(CacheMigrationEntry entry) {
        String name = entry.cacheName();

        if (name == null)
            throw new IgniteException("Cache migration entry is missing its destination cache name.");

        org.apache.ignite.client.ClientCache<Object, Object> cache = client.<Object, Object>cache(name).withKeepBinary();
        Long expireTime = entry.expireTime();
        long now = System.currentTimeMillis();

        if (expireTime != null && expireTime > 0 && expireTime <= now)
            return;

        GridCacheVersion version = entry.version();

        if (version != null) {
            long expire = expireTime == null ? 0 : expireTime;
            T3<Object, GridCacheVersion, Long> value = new T3<>(entry.value(), version.conflictVersion(), expire);

            ((TcpClientCache<Object, Object>)cache).putAllConflict(Collections.singletonMap(entry.key(), value));
        }
        else if (expireTime == null)
            cache.put(entry.key(), entry.value());
        else {
            Duration ttl = expireTime == 0 ? Duration.ETERNAL :
                new Duration(TimeUnit.MILLISECONDS, expireTime - now);

            cache.withExpirePolicy(new ModifiedExpiryPolicy(ttl)).put(entry.key(), entry.value());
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
