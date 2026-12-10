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

package org.apache.ignite.util.migration.category.datastructures;

import java.util.HashMap;
import java.util.List;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.datastructures.GridCacheCountDownLatchValue;
import org.apache.ignite.internal.processors.datastructures.GridCacheLockState;
import org.apache.ignite.internal.processors.datastructures.GridCacheSemaphoreState;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationsTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataTransferrer;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;

/** Transfers values from existing data-structure backing caches. */
public class DataStructuresTransferrer extends AbstractCategoryTransferrer<IgniteEx, CacheMigrationEntry> {
    /** */
    private final IgniteEx src;

    /** */
    private final IgniteLogger log;

    /** */
    private final CacheDataMigrationConfiguration mCfg;

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param mCfg Cache data transfer settings.
     */
    public DataStructuresTransferrer(IgniteEx src, IgniteLogger log, CacheDataMigrationConfiguration mCfg) {
        super(src, IgniteMigrationCategory.CACHE_ENTRY, CacheMigrationEntry.class, log);

        this.src = src;
        this.log = log;
        this.mCfg = mCfg;
    }

    /** Transfers backing-cache entries using the source cache names. */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        List<CacheConfigurationMigrationEntity> caches = CacheConfigurationsTransferrer.sourceCaches(src, CacheType.DATA_STRUCTURES);

        for (CacheConfigurationMigrationEntity cache : caches) {
            CacheConfigurationMigrationEntity entity = new CacheConfigurationMigrationEntity(
                cache.sourceName(),
                cache.configuration(),
                false,
                CacheType.DATA_STRUCTURES,
                true
            );

            dest.accept(IgniteMigrationCategory.CACHE_CONFIGURATION, entity);
        }

        new DataTransferrer(src, log, mCfg, caches).transfer(dest);
    }

    /** Rebases cluster timestamps without transferring source node or thread ownership. */
    private static Object prepareDestinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
        long gridStartTime = ctx.discovery().gridStartTime();

        Object val = entry.value();

        if (val instanceof GridCacheCountDownLatchValue latch) {
            GridCacheCountDownLatchValue res = new GridCacheCountDownLatchValue(
                latch.initialCount(),
                latch.autoDelete(),
                gridStartTime
            );

            res.set(latch.get());

            return res;
        }

        if (val instanceof GridCacheSemaphoreState sem) {
            int permits = sem.getCount();

            if (sem.getWaiters() != null) {
                for (int permitsByNode : sem.getWaiters().values())
                    permits += permitsByNode;
            }

            return new GridCacheSemaphoreState(permits, new HashMap<>(), sem.isFailoverSafe(), gridStartTime);
        }

        if (val instanceof GridCacheLockState lock)
            return new GridCacheLockState(0, null, 0, lock.isFailoverSafe(), lock.isFair(), gridStartTime);

        return val;
    }

    /** Transfers entries using the shared cache-data reader and writer pipeline. */
    private static final class DataTransferrer extends CacheDataTransferrer {
        /**
         * @param src Connected thick source.
         * @param log Logger.
         * @param cfg Data transfer settings.
         * @param caches Selected data-structure backing caches.
         */
        private DataTransferrer(
            IgniteEx src,
            IgniteLogger log,
            CacheDataMigrationConfiguration cfg,
            List<CacheConfigurationMigrationEntity> caches
        ) {
            super(src, log, cfg, caches, CacheType.DATA_STRUCTURES);
        }

        /** Data-structure entries use destination versions rather than user-cache CDC conflict versions. */
        @Override protected boolean preserveConflictVersions() {
            return false;
        }

        /** {@inheritDoc} */
        @Override protected Object destinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
            return prepareDestinationValue(ctx, entry);
        }
    }
}
