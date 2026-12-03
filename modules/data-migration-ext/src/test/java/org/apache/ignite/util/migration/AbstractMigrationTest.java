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

import java.util.Collections;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheManagerAdapter;
import org.apache.ignite.internal.processors.cache.version.CacheVersionConflictResolver;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionConflictContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionedEntryEx;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginConfiguration;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.plugin.PluginProvider;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteIgniteMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientIgniteIgniteMigrationEndpoint;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;

/** Shared cluster fixture and helpers for category-specific migration integration tests. */
public abstract class AbstractMigrationTest extends GridCommonAbstractTest {
    /** Source cluster name prefix. */
    protected static final String SRC = "src";

    /** Destination cluster name prefix. */
    protected static final String DEST = "dest";

    /** Source cluster discovery port. */
    private static final int SRC_PORT = 47500;

    /** Destination cluster discovery port. */
    private static final int DEST_PORT = 47600;

    /** Number of nodes in each test cluster. */
    protected static final int CLUSTER_NODES = 2;

    /** Test cluster loopback address. */
    protected static final String LOOPBACK_HOST = "127.0.0.1";

    /** Source cluster client. */
    protected IgniteEx src;

    /** Destination cluster client. */
    protected IgniteEx dest;

    /** Optional plugin provider. */
    protected @Nullable Supplier<PluginProvider<PluginConfiguration>> pluginProvider = DefaultTestPluginProvider::new;

    /** Keeps migration integration scenarios within a short timeout. */
    @Override protected long getTestTimeout() {
        return 60_000;
    }

    /** {@inheritDoc} */
    @Override public String getTestIgniteInstanceName(int idx) {
        return idx < CLUSTER_NODES ? SRC + "-" + idx : DEST + "-" + (idx - CLUSTER_NODES);
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        int port = name.startsWith(DEST) ? DEST_PORT : SRC_PORT;

        cfg.setDiscoverySpi(new TcpDiscoverySpi().setLocalPort(port).setLocalPortRange(10)
            .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(Collections.singleton(LOOPBACK_HOST + ':' + port))));

        cfg.setPeerClassLoadingEnabled(true);

        cfg.setIncludeEventTypes(EVT_CACHE_QUERY_OBJECT_READ);

        if (pluginProvider != null)
            cfg.setPluginProviders(pluginProvider.get());

        cfg.setDataStorageConfiguration(new DataStorageConfiguration().setDefaultDataRegionConfiguration(
            new DataRegionConfiguration().setPersistenceEnabled(false)));

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        cleanPersistenceDir();
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        cleanPersistenceDir();

        super.afterTest();
    }

    /** Starts source and destination clusters with the configured node count. */
    protected void startClusters() throws Exception {
        startGridsMultiThreaded(0, CLUSTER_NODES);
        startGridsMultiThreaded(CLUSTER_NODES, CLUSTER_NODES);

        src = grid(SRC + "-0");
        dest = grid(DEST + "-0");

        assertEquals(CLUSTER_NODES, src.cluster().nodes().size());
        assertEquals(CLUSTER_NODES, dest.cluster().nodes().size());

        assertFalse(src.cluster().nodes().stream().anyMatch(srcNode -> dest.cluster().nodes().stream()
            .anyMatch(destNode -> destNode.id().equals(srcNode.id()))));
    }

    /** Source endpoint targeting the source cluster. */
    protected IgniteMigrationOrigin<?> sourceEndpoint(boolean thick) throws Exception {
        return thick
            ? ThickClientIgniteIgniteMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true))
            : ThinClientIgniteIgniteMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(SRC + "-0")));
    }

    /** Destination endpoint targeting the destination cluster. */
    protected IgniteIgniteMigrationConsuner<?> destinationEndpoint(boolean thick) throws Exception {
        return thick
            ? ThickClientIgniteIgniteMigrationEndpoint.create(getConfiguration(DEST + "-writer").setClientMode(true))
            : ThinClientIgniteIgniteMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(DEST + "-0")));
    }

    /** Runs migration through a configured thick/thin endpoint pair. */
    protected void migrate(boolean srcThick, boolean destThick, IgniteToIgniteMigrationConfiguration cfg) throws Exception {
        migrate(srcThick, destinationEndpoint(destThick), cfg);
    }

    /** Runs migration from the configured source endpoint to the supplied destination. */
    protected void migrate(boolean srcThick, IgniteIgniteMigrationConsuner<?> dest, IgniteToIgniteMigrationConfiguration cfg) throws Exception {
        IgniteMigrationOrigin<?> src = sourceEndpoint(srcThick);

        IgniteToIgniteMigration.start(src, dest, cfg.logger(log));
    }

    /** Thin-client listener address for the named test cluster. */
    protected String thinAddress(String nodeName) {
        IgniteEx server = grid(nodeName);
        
        return LOOPBACK_HOST + ':' + server.context().clientListener().port();
    }

    /** Accepts records while retaining their versions, as a conflict-enabled destination does. */
    private static class TestConflictResolver<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V>, CacheVersionConflictResolver {
        /** {@inheritDoc} */
        @Override public CacheVersionConflictResolver conflictResolver() {
            return this;
        }

        /** {@inheritDoc} */
        @Override public <K1, V1> GridCacheVersionConflictContext<K1, V1> resolve(
            CacheObjectValueContext ctx,
            GridCacheVersionedEntryEx<K1, V1> oldEntry,
            GridCacheVersionedEntryEx<K1, V1> newEntry,
            boolean atomicVerComparator
        ) {
            GridCacheVersionConflictContext<K1, V1> res = new GridCacheVersionConflictContext<>(ctx, oldEntry, newEntry);

            res.useNew();

            return res;
        }
    }

    /** Test plugin provider for cache conflict resolution. */
    private static class DefaultTestPluginProvider extends AbstractTestPluginProvider {
        /** {@inheritDoc} */
        @Override public String name() {
            return "MigrationConflictResolver";
        }

        /** {@inheritDoc} */
        @Override public <T> T createComponent(PluginContext ctx, Class<T> cls) {
            return cls == CacheConflictResolutionManager.class ? (T)new TestConflictResolver<Object, Object>() : null;
        }
    }

    /** Shared custom value for cache data and binary metadata migration tests. */
    protected static class CustomData {
        /** */
        private final String name;

        /** */
        private final int age;

        /** */
        private final String city;

        /** */
        public CustomData(String name, int age, String city) {
            this.name = name;
            this.age = age;
            this.city = city;
        }

        /** {@inheritDoc} */
        @Override public boolean equals(Object obj) {
            if (this == obj)
                return true;

            if (obj == null || getClass() != obj.getClass())
                return false;

            CustomData other = (CustomData)obj;
            return age == other.age && Objects.equals(name, other.name) && Objects.equals(city, other.city);
        }

        /** {@inheritDoc} */
        @Override public int hashCode() {
            return Objects.hash(name, age, city);
        }
    }
}
