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

package org.apache.ignite.util.migration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.CachePeekMode;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.cache.configuration.ThinClientCacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheDataTransferrer;
import org.apache.ignite.util.migration.category.cache.data.ThinClientCacheDataTransferrer;
import org.apache.ignite.util.migration.category.datastructures.DataStructuresTransferrer;
import org.apache.ignite.util.migration.category.metastorage.MetastorageTransferrer;
import org.apache.ignite.util.migration.category.metastorage.SqlViewsTransferrer;
import org.apache.ignite.util.migration.category.type.BinaryMetadataTransferrer;
import org.apache.ignite.util.migration.category.type.ThinClientBinaryMetadataTransferrer;
import org.apache.ignite.util.migration.category.type.ThinClientTypeMappingsTransferrer;
import org.apache.ignite.util.migration.category.type.TypeMappingsTransferrer;

/** Connects migration endpoints and runs the data category transferrers. */
public class IgniteToIgniteMigration {
    /**
     * Runs the migration.
     *
     * @param from Source endpoint.
     * @param to Destination endpoint.
     * @param mCfg Migration configuration.
     */
    public static void start(
        IgniteMigrationOrigin<?> from,
        IgniteMigrationConsumer<?> to,
        IgniteToIgniteMigrationConfiguration mCfg
    ) {
        long start = System.nanoTime();

        IgniteLogger log = mCfg.logger();

        if (log.isInfoEnabled())
            log.info("Starting data migration [time=" + System.currentTimeMillis() + "].");

        mCfg.validate();

        if (log.isInfoEnabled()) {
            if (mCfg.noBinaryMetadataCreate())
                log.info("Binary metadata transfer is disabled.");

            if (mCfg.noMappingsCreate())
                log.info("Type mapping transfer is disabled.");

            if (mCfg.getCacheData().skipExpireTime())
                log.info("Source entry expiration times will not be transferred.");

            if (mCfg.getCacheData().skipConflictVersion())
                log.info("Source entry conflict versions will not be transferred.");

            if (!mCfg.moveDataStructures())
                log.info("Data structure transfer is disabled.");
        }

        try (from; to) {
            from.connect();
            to.connect();

            Object src = from.origin();
            Object dest = to.origin();

            if (!(src instanceof IgniteEx || src instanceof IgniteClient))
                throw new IgniteException("Migration source has to be an Ignite thick or thin client.");

            mCfg.getCacheData().validate(src instanceof IgniteEx);

            // The migration DataStreamer path also uses IgniteEx cache context for binary and data-structure values.
            if (mCfg.getCacheData().useDataStreamer() && !(dest instanceof IgniteEx))
                throw new IgniteException("DataStreamer is configured. It requires an Ignite thick client destination connection.");

            if (sameCluster(src, dest))
                throw new IgniteException("Source and destination must be different clusters.");

            if (src instanceof IgniteEx src0)
                runThickSrcPipeline(to, src0, mCfg);
            else
                runThinSrcPipeline(to, (IgniteClient)src, mCfg);

            if (log.isInfoEnabled())
                log.info("Data migration completed [elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) + "].");
        }
    }

    /** Runs the migration with a {@link Ignite} client connection. */
    private static void runThickSrcPipeline(IgniteMigrationConsumer<?> to, IgniteEx src, IgniteToIgniteMigrationConfiguration mCfg) {
        IgniteLogger log = mCfg.logger();

        if (!mCfg.noBinaryMetadataCreate() && supports(to, IgniteMigrationCategory.BINARY_METADATA, log))
            new BinaryMetadataTransferrer(src, log).transfer(to);

        if (!mCfg.noMappingsCreate() && supports(to, IgniteMigrationCategory.TYPE_MAPPING, log))
            new TypeMappingsTransferrer(src, log).transfer(to);

        CacheConfigurationsTransferrer cacheCfgTransferrer = new CacheConfigurationsTransferrer(src, mCfg.getCache(), log);

        boolean cacheCfgSupported = supports(to, IgniteMigrationCategory.CACHE_CONFIGURATION, log);
        boolean cacheEntrySupported = supports(to, IgniteMigrationCategory.CACHE_ENTRY, log);

        if (cacheCfgSupported && !mCfg.getCache().noCacheCreate() && to.origin() instanceof IgniteClient) {
            log.warning("Thin destination supports only a subset of cache configuration properties. " +
                "Unsupported settings, including cache store, interceptor and eviction settings, will not be copied.");
        }

        if (cacheCfgSupported)
            cacheCfgTransferrer.transfer(to);
        else if (cacheEntrySupported)
            cacheCfgTransferrer.prepare();

        List<CacheConfigurationMigrationEntity> preparedCaches = cacheCfgTransferrer.cachesConfigurations();

        if (cacheEntrySupported && !preparedCaches.isEmpty() && !mCfg.getCacheData().skipConflictVersion()) {
            List<CacheConfigurationMigrationEntity> nonEmptyCaches = new ArrayList<>();

            for (CacheConfigurationMigrationEntity cache : preparedCaches) {
                if (src.cache(cache.sourceName()).sizeLong(CachePeekMode.PRIMARY) > 0)
                    nonEmptyCaches.add(cache);
            }

            if (!nonEmptyCaches.isEmpty() && mCfg.getCacheData().useDataStreamer()) {
                throw new IgniteException("DataStreamer cannot preserve cache entry conflict versions. " +
                    "Use '--skip-cdc-info' or disable DataStreamer.");
            }

            if (to.origin() instanceof IgniteEx dest)
                validateConflictResolvers(dest, nonEmptyCaches);
        }

        DataStructuresTransferrer structuresTransferrer = null;

        if (mCfg.moveDataStructures() && to.origin() instanceof IgniteEx dest && cacheEntrySupported) {
            if (cacheCfgSupported) {
                structuresTransferrer = new DataStructuresTransferrer(src, log, mCfg.getCacheData(), mCfg.getCache().noCacheCreate(),
                    mCfg.overwriteDataStructures());

                structuresTransferrer.prepare(dest);
            }
            else
                log.warning("Data structures are not transferred because the destination does not support cache configurations.");
        }
        else if (mCfg.moveDataStructures() && !(to.origin() instanceof IgniteEx))
            log.warning("Data structures are not transferred because the destination is not a thick client node.");

        boolean metastorageSupported = supports(to, IgniteMigrationCategory.METASTORAGE_ENTRY, log);

        if (metastorageSupported)
            new MetastorageTransferrer(src, log, mCfg.getMetastorage()).transfer(to);

        if (cacheEntrySupported)
            new CacheDataTransferrer(src, log, mCfg.getCacheData(), preparedCaches).transfer(to);

        if (structuresTransferrer != null)
            structuresTransferrer.transfer(to);

        if (metastorageSupported) {
            try {
                new SqlViewsTransferrer(src, log, mCfg.getMetastorage()).transfer(to);
            }
            catch (RuntimeException e) {
                log.warning("SQL views could not be transferred; cache data migration has completed.", e);
            }
        }
    }

    /** Validates locally available destination cache conflict resolvers before cache data is transferred. */
    private static void validateConflictResolvers(IgniteEx dest, List<CacheConfigurationMigrationEntity> caches) {
        List<String> missing = new ArrayList<>();

        for (CacheConfigurationMigrationEntity cache : caches) {
            String name = cache.configuration().getName();

            if (dest.context().cache().cacheDescriptor(name) == null)
                continue;

            try {
                IgniteInternalCache<?, ?> destCache = dest.context().cache().getOrStartCache(name);

                if (!destCache.context().conflictNeedResolve())
                    missing.add(name);
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to open destination cache [cache='" + name + "'].", e);
            }
        }

        if (!missing.isEmpty()) {
            throw new IgniteException("Conflict resolution must be configured on the destination servers and client node " +
                "to preserve conflict versions [caches=" + missing + "]. Use '--skip-cdc-info' to ignore source versions.");
        }
    }

    /** Runs the categories that can operate with a thin source connection. */
    private static void runThinSrcPipeline(
        IgniteMigrationConsumer<?> to,
        IgniteClient src,
        IgniteToIgniteMigrationConfiguration mCfg
    ) {
        IgniteLogger log = mCfg.logger();

        log.warning("Thin-client mode transfers binary metadata known to the thin source and Java mappings whose " +
            "classes are available to the migration process. Unavailable mappings, distributed metastorage, SQL " +
            "views, dynamic cluster settings, SQL-created flags and data-structure state are not transferred. " +
            "Thin cache configuration is limited to ClientCacheConfiguration properties.");

        ThinClientCacheConfigurationsTransferrer cacheTransferrer =
            new ThinClientCacheConfigurationsTransferrer(src, mCfg.getCache(), log);

        Set<Integer> transferredTypeIds = Collections.emptySet();

        boolean skipBinaryMeta = mCfg.noBinaryMetadataCreate() || !supports(to, IgniteMigrationCategory.BINARY_METADATA, log);
        boolean skipTypeMappings = mCfg.noMappingsCreate() || !supports(to, IgniteMigrationCategory.TYPE_MAPPING, log);

        if (!skipBinaryMeta) {
            ThinClientBinaryMetadataTransferrer binaryTransferrer = new ThinClientBinaryMetadataTransferrer(src, log);

            binaryTransferrer.transfer(to);

            transferredTypeIds = binaryTransferrer.transferredTypeIds();
        }

        if (!skipTypeMappings)
            new ThinClientTypeMappingsTransferrer(src, log).transfer(to);

        boolean cacheCfgSupported = supports(to, IgniteMigrationCategory.CACHE_CONFIGURATION, log);
        boolean cacheEntrySupported = supports(to, IgniteMigrationCategory.CACHE_ENTRY, log);

        if (cacheCfgSupported)
            cacheTransferrer.transfer(to);
        else if (cacheEntrySupported)
            cacheTransferrer.prepare();

        List<CacheConfigurationMigrationEntity> preparedCaches = cacheTransferrer.cachesConfigurations();

        if (cacheEntrySupported) {
            new ThinClientCacheDataTransferrer(src, log, mCfg.getCacheData(), preparedCaches,
                skipBinaryMeta, skipTypeMappings, transferredTypeIds).transfer(to);
        }
    }

    /** Checks destination support and reports categories that will not be transferred. */
    private static boolean supports(IgniteMigrationConsumer<?> dest, IgniteMigrationCategory category, IgniteLogger log) {
        if (dest.supports(category))
            return true;

        log.warning("Migration category is not supported by the destination and will be skipped [category=" + category + "].");

        return false;
    }

    /** @return {@code false} when either connection type is unknown, because the cluster cannot be verified. */
    private static boolean sameCluster(Object src, Object dest) {
        if (src instanceof Ignite srcIgnite && dest instanceof Ignite destIgnite)
            return srcIgnite.cluster().id().equals(destIgnite.cluster().id());

        if (!(src instanceof Ignite || src instanceof IgniteClient) ||
            !(dest instanceof Ignite || dest instanceof IgniteClient))
            return false;

        return !Collections.disjoint(serverNodeIds(src), serverNodeIds(dest));
    }

    /** Gets server node IDs exposed by either endpoint type. */
    private static Set<java.util.UUID> serverNodeIds(Object origin) {
        Set<java.util.UUID> res = new HashSet<>();

        if (origin instanceof Ignite ignite) {
            for (ClusterNode node : ignite.cluster().forServers().nodes())
                res.add(node.id());
        }
        else {
            for (ClusterNode node : ((IgniteClient)origin).cluster().forServers().nodes())
                res.add(node.id());
        }

        return res;
    }
}
