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

package org.apache.ignite.util.migration.category.cache.configuration;

import java.util.ArrayList;
import java.util.List;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.DynamicCacheDescriptor;

/** Transfers cache configurations with a thick-client source. */
public class CacheConfigurationsTransferrer extends AbstractCacheConfigurationsTransferrer<IgniteEx> {
    /**
     * @param src Connected source node.
     * @param cfg Migration settings.
     * @param log Logger.
     */
    public CacheConfigurationsTransferrer(IgniteEx src, CacheMigrationConfiguration cfg, IgniteLogger log) {
        super(src, cfg, true, log);
    }

    /** {@inheritDoc} */
    @Override List<CacheConfigurationMigrationEntity> sourceCaches() {
        return sourceCaches(origin, CacheType.USER, mCfg, log);
    }

    /**
     * Collects source cache configurations of the requested type.
     *
     * @param src Source to read.
     * @param cacheType Cache type to include.
     * @param mCfg User cache selection and enrichment settings, or {@code null} for data-structure caches.
     * @param log Logger.
     * @return Selected caches configurations entities.
     */
    public static List<CacheConfigurationMigrationEntity> sourceCaches(
        IgniteEx src,
        CacheType cacheType,
        CacheMigrationConfiguration mCfg,
        IgniteLogger log
    ) {
        List<CacheConfigurationMigrationEntity> res = new ArrayList<>();

        for (DynamicCacheDescriptor desc : src.context().cache().cacheDescriptors().values()) {
            if (desc.cacheType() != cacheType)
                continue;

            if (mCfg != null && !mCfg.includes(desc.cacheConfiguration())) {
                if (log.isInfoEnabled())
                    log.info("Skipped cache [sourceName='" + desc.cacheName() + "', reason='cache or cache group filter'].");

                continue;
            }

            CacheConfiguration<?, ?> cacheCfg;

            if (mCfg != null && mCfg.skipEnrichment()) {
                cacheCfg = new CacheConfiguration<>(src.context().cache().splitter().split(desc).get1());

                cacheCfg.setReadThrough(false);
                cacheCfg.setWriteThrough(false);
                cacheCfg.setWriteBehindEnabled(false);
                cacheCfg.setLoadPreviousValue(false);

                log.warning("Separately serialized cache configuration fields are skipped [cache='" + desc.cacheName() +
                    "']. Store, interceptor and eviction settings may be missing; store operations are disabled.");
            }
            else {
                try {
                    cacheCfg = new CacheConfiguration<>(src.context().cache().enricher().enrichFully(
                        desc.cacheConfiguration(), desc.cacheConfigurationEnrichment()));
                }
                catch (IgniteException e) {
                    throw new IgniteException("Failed to restore cache configuration [cache='" + desc.cacheName() +
                        "']. Check that cache configuration classes and dependencies are on the migration classpath, " +
                        "or use '--skip-cache-config-enrichment' to skip separately serialized fields.", e);
                }
            }

            // Use the live SQL schema: the original query entities may not reflect later column or index changes.
            cacheCfg.clearQueryEntities();

            cacheCfg.setQueryEntities(desc.schema().entities());

            res.add(new CacheConfigurationMigrationEntity(
                cacheCfg.getName(), cacheCfg, desc.sql(), cacheType, false));
        }

        return res;
    }
}
