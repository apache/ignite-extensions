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
import java.util.Arrays;
import java.util.List;
import javax.cache.configuration.Factory;
import javax.cache.expiry.ExpiryPolicy;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.client.ClientAffinityConfiguration;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.processors.cache.CacheType;

/** Transfers cache configurations read from a thin-client source. */
public class ThinClientCacheConfigurationsTransferrer extends AbstractCacheConfigurationsTransferrer<IgniteClient> {
    /**
     * @param src Connected thin-client source.
     * @param cfg Cache migration settings.
     * @param log Logger.
     */
    public ThinClientCacheConfigurationsTransferrer(IgniteClient src, CacheMigrationConfiguration cfg, IgniteLogger log) {
        super(src, cfg, true, log);
    }

    /** {@inheritDoc} */
    @Override protected List<CacheConfigurationMigrationEntity> sourceCaches() {
        List<CacheConfigurationMigrationEntity> res = new ArrayList<>();

        for (String name : origin.cacheNames()) {
            CacheConfiguration<?, ?> cacheCfg = toCacheConfiguration(origin.cache(name).getConfiguration());

            res.add(new CacheConfigurationMigrationEntity(name, cacheCfg, false, CacheType.USER, false));
        }

        return res;
    }

    /** Converts exposed thin-client properties to a full configuration, reusing query entities. */
    private static CacheConfiguration<?, ?> toCacheConfiguration(ClientCacheConfiguration cfg) {
        CacheConfiguration<Object, Object> res = new CacheConfiguration<>();

        res.setName(cfg.getName());
        res.setAtomicityMode(cfg.getAtomicityMode());
        res.setBackups(cfg.getBackups());
        res.setCacheMode(cfg.getCacheMode());
        res.setGroupName(cfg.getGroupName());
        res.setEagerTtl(cfg.isEagerTtl());
        res.setPartitionLossPolicy(cfg.getPartitionLossPolicy());
        res.setReadFromBackup(cfg.isReadFromBackup());
        res.setWriteSynchronizationMode(cfg.getWriteSynchronizationMode());
        res.setCopyOnRead(cfg.isCopyOnRead());
        res.setDataRegionName(cfg.getDataRegionName());
        res.setStatisticsEnabled(cfg.isStatisticsEnabled());
        res.setSqlEscapeAll(cfg.isSqlEscapeAll());
        res.setSqlIndexMaxInlineSize(cfg.getSqlIndexMaxInlineSize());
        res.setSqlSchema(cfg.getSqlSchema());
        QueryEntity[] entities = cfg.getQueryEntities();

        res.setQueryEntities(entities == null ? null : Arrays.asList(entities));

        if (cfg.getKeyConfiguration() != null)
            res.setKeyConfiguration(cfg.getKeyConfiguration().clone());

        if (cfg.getExpiryPolicy() != null) {
            ExpiryPolicy expiry = cfg.getExpiryPolicy();

            res.setExpiryPolicyFactory((Factory<ExpiryPolicy>)() -> expiry);
        }

        ClientAffinityConfiguration aff = cfg.getAffinityConfiguration();

        if (aff != null && aff.getPartitions() > 0)
            res.setAffinity(new RendezvousAffinityFunction(aff.isExcludeNeighbors(), aff.getPartitions()));

        return res;
    }

    /**
     * Converts a cache configuration to the subset supported by thin-client cache creation.
     *
     * @param cfg Full cache configuration.
     * @return Thin-client cache configuration.
     */
    public static ClientCacheConfiguration toClientCacheConfiguration(CacheConfiguration<?, ?> cfg) {
        ClientCacheConfiguration res = new ClientCacheConfiguration()
            .setName(cfg.getName())
            .setAtomicityMode(cfg.getAtomicityMode())
            .setBackups(cfg.getBackups())
            .setCacheMode(cfg.getCacheMode())
            .setGroupName(cfg.getGroupName())
            .setEagerTtl(cfg.isEagerTtl())
            .setPartitionLossPolicy(cfg.getPartitionLossPolicy())
            .setReadFromBackup(cfg.isReadFromBackup())
            .setWriteSynchronizationMode(cfg.getWriteSynchronizationMode())
            .setCopyOnRead(cfg.isCopyOnRead())
            .setStatisticsEnabled(cfg.isStatisticsEnabled())
            .setSqlEscapeAll(cfg.isSqlEscapeAll())
            .setSqlIndexMaxInlineSize(cfg.getSqlIndexMaxInlineSize())
            .setSqlSchema(cfg.getSqlSchema())
            .setQueryEntities(cfg.getQueryEntities() == null ? null : cfg.getQueryEntities().toArray(new QueryEntity[0]));

        if (cfg.getDataRegionName() != null)
            res.setDataRegionName(cfg.getDataRegionName());

        if (cfg.getKeyConfiguration() != null)
            res.setKeyConfiguration(cfg.getKeyConfiguration().clone());

        Factory<ExpiryPolicy> expiryFactory = cfg.getExpiryPolicyFactory();

        if (expiryFactory != null)
            res.setExpiryPolicy(expiryFactory.create());

        if (cfg.getAffinity() instanceof RendezvousAffinityFunction aff) {
            res.setAffinityConfiguration(new ClientAffinityConfiguration()
                .setPartitions(aff.getPartitions())
                .setExcludeNeighbors(aff.isExcludeNeighbors()));
        }

        return res;
    }
}
