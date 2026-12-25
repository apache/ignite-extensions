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

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheObjectValueContext;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.GridCacheManagerAdapter;
import org.apache.ignite.internal.processors.cache.persistence.CacheDataRow;
import org.apache.ignite.internal.processors.cache.version.CacheVersionConflictResolver;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionConflictContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionedEntryEx;
import org.apache.ignite.internal.util.GridJavaProcess;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginConfiguration;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.plugin.PluginProvider;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.apache.ignite.testframework.junits.multijvm.IgniteNodeRunner;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientIgniteMigrationEndpoint;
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

    /** Thin-client port of the first remote source server. */
    private static final int SRC_CLIENT_PORT = 10800;

    /** Thin-client port of the first remote destination server. */
    private static final int DEST_CLIENT_PORT = 10900;

    /** Processes hosting individual server nodes. */
    private final List<GridJavaProcess> serverProcesses = new ArrayList<>();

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
        return 120_000L;
    }

    /** {@inheritDoc} */
    @Override public String getTestIgniteInstanceName(int idx) {
        return idx < CLUSTER_NODES ? SRC + "-" + idx : DEST + "-" + (idx - CLUSTER_NODES);
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        int port = name.startsWith(DEST) ? DEST_PORT : SRC_PORT;

        boolean serverNode = name.equals(SRC + "-0") || name.equals(SRC + "-1") ||
            name.equals(DEST + "-0") || name.equals(DEST + "-1");

        int nodeIdx = name.endsWith("-1") ? 1 : 0;

        cfg.setDiscoverySpi(new TcpDiscoverySpi().setLocalPort(serverNode ? port + nodeIdx : port)
            .setLocalPortRange(serverNode ? 0 : 10)
            .setIpFinder(new TcpDiscoveryVmIpFinder().setAddresses(Collections.singleton(LOOPBACK_HOST + ':' + port))));

        cfg.setPeerClassLoadingEnabled(true);

        if (isMultiJvm() && serverNode) {
            int clientPort = name.startsWith(DEST) ? DEST_CLIENT_PORT : SRC_CLIENT_PORT;

            cfg.setClientConnectorConfiguration(new ClientConnectorConfiguration().setPort(clientPort + nodeIdx).setPortRange(0));
        }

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
        try {
            if (src != null)
                src.close();

            if (dest != null)
                dest.close();

            for (GridJavaProcess proc : serverProcesses)
                proc.kill();

            serverProcesses.clear();

            stopAllGrids();
        }
        finally {
            cleanPersistenceDir();

            super.afterTest();
        }
    }

    /** Starts source and destination clusters with the configured node count. */
    protected void startClusters() throws Exception {
        if (isMultiJvm()) {
            startServerProcess(SRC + "-0");
            startServerProcess(SRC + "-1");

            IgniteConfiguration srcCfg = getConfiguration(SRC + "-control").setClientMode(true);
            srcCfg.setIgniteInstanceName(SRC + "-control");
            src = (IgniteEx)Ignition.start(srcCfg);

            startServerProcess(DEST + "-0");
            startServerProcess(DEST + "-1");

            IgniteConfiguration destCfg = getConfiguration(DEST + "-control").setClientMode(true);
            destCfg.setIgniteInstanceName(DEST + "-control");
            dest = (IgniteEx)Ignition.start(destCfg);

            assertTrue("Source servers did not join the cluster", GridTestUtils.waitForCondition(
                () -> src.cluster().forServers().nodes().size() == CLUSTER_NODES, 30_000));
            assertTrue("Destination servers did not join the cluster", GridTestUtils.waitForCondition(
                () -> dest.cluster().forServers().nodes().size() == CLUSTER_NODES, 30_000));

            Collection<String> srcJvms = src.compute(src.cluster().forServers()).broadcast(
                (IgniteCallable<String>)() -> ManagementFactory.getRuntimeMXBean().getName());
            Collection<String> destJvms = dest.compute(dest.cluster().forServers()).broadcast(
                (IgniteCallable<String>)() -> ManagementFactory.getRuntimeMXBean().getName());

            assertEquals(CLUSTER_NODES, new HashSet<>(srcJvms).size());
            assertEquals(CLUSTER_NODES, new HashSet<>(destJvms).size());
            assertTrue(Collections.disjoint(srcJvms, destJvms));
            assertFalse(srcJvms.contains(ManagementFactory.getRuntimeMXBean().getName()));

            assertFalse(destJvms.contains(ManagementFactory.getRuntimeMXBean().getName()));
        }
        else {
            startGridsMultiThreaded(0, CLUSTER_NODES);

            src = grid(SRC + "-0");

            startGridsMultiThreaded(CLUSTER_NODES, CLUSTER_NODES);

            dest = grid(DEST + "-0");
        }

        assertEquals(CLUSTER_NODES, src.cluster().forServers().nodes().size());
        assertEquals(CLUSTER_NODES, dest.cluster().forServers().nodes().size());

        assertFalse(src.cluster().nodes().stream().anyMatch(srcNode -> dest.cluster().nodes().stream()
            .anyMatch(destNode -> destNode.id().equals(srcNode.id()))));
    }

    /** Starts one Ignite server in a dedicated JVM using the test framework's standard node runner. */
    private void startServerProcess(String name) throws Exception {
        IgniteConfiguration cfg = getConfiguration(name);

        int clientPort = cfg.getClientConnectorConfiguration().getPort();

        String cfgFile = IgniteNodeRunner.storeToFile(cfg, false);

        List<String> jvmArgs = new ArrayList<>(U.jvmArgs());

        jvmArgs.add("-cp");
        String clsPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));

        String extra = name.startsWith(SRC) ? sourceServerClassPath() : null;

        if (extra != null)
            clsPath += java.io.File.pathSeparator + extra;

        jvmArgs.add(clsPath);

        serverProcesses.add(GridJavaProcess.exec(IgniteNodeRunner.class.getName(), cfgFile, log, log::info, null, null, jvmArgs, null));

        assertTrue("Server did not start [name=" + name + ", port=" + clientPort + ']', GridTestUtils.waitForCondition(() -> {
            try (Socket ignored = new Socket(LOOPBACK_HOST, clientPort)) {
                return true;
            }
            catch (IOException ignored) {
                return false;
            }
        }, 30_000));
    }

    /** @return Additional classpath for source server JVMs, if required by the test. */
    protected @Nullable String sourceServerClassPath() throws Exception {
        return null;
    }

    /** Source endpoint targeting the source cluster. */
    protected IgniteMigrationOrigin<?> sourceEndpoint(boolean thick) throws Exception {
        return thick
            ? ThickClientIgniteMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true))
            : ThinClientIgniteMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(SRC + "-0")));
    }

    /** Destination endpoint targeting the destination cluster. */
    protected IgniteMigrationConsumer<?> destinationEndpoint(boolean thick) throws Exception {
        return thick
            ? ThickClientIgniteMigrationEndpoint.create(getConfiguration(DEST + "-writer").setClientMode(true))
            : ThinClientIgniteMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(DEST + "-0")));
    }

    /** Runs migration through a configured thick/thin endpoint pair. */
    protected void migrate(boolean srcThick, boolean destThick, IgniteMigrationConfiguration cfg) throws Exception {
        migrate(srcThick, destinationEndpoint(destThick), cfg);
    }

    /** Runs migration from the configured source endpoint to the supplied destination. */
    protected void migrate(boolean srcThick, IgniteMigrationConsumer<?> dest, IgniteMigrationConfiguration cfg) throws Exception {
        IgniteToIgniteMigration.start(sourceEndpoint(srcThick), dest, cfg.logger(log));
    }

    /** Executes SQL against the PUBLIC schema. */
    protected static List<List<?>> sql(IgniteEx node, String sql) {
        return node.context().query().querySqlFields(new SqlFieldsQuery(sql).setSchema("PUBLIC"), false).getAll();
    }

    /** Reads expiration and conflict version on the primary server under the checkpoint lock. */
    protected static T2<Long, GridCacheVersion> row(IgniteEx node, String name, Object key) {
        return node.compute().affinityCall(name, key, () -> {
            GridCacheContext<?, ?> ctx = ((IgniteEx)Ignition.localIgnite()).cachex(name).context();

            ctx.shared().database().checkpointReadLock();

            try {
                CacheDataRow row = ctx.offheap().read(ctx, ctx.toCacheKeyObject(key));

                return new T2<>(row.expireTime(), row.version().conflictVersion());
            }
            finally {
                ctx.shared().database().checkpointReadUnlock();
            }
        });
    }

    /** Thin-client listener address for the named test cluster. */
    protected String thinAddress(String nodeName) {
        if (isMultiJvm()) {
            int base = nodeName.startsWith(DEST) ? DEST_CLIENT_PORT : SRC_CLIENT_PORT;

            return LOOPBACK_HOST + ':' + (base + (nodeName.endsWith("-1") ? 1 : 0));
        }

        return LOOPBACK_HOST + ':' + grid(nodeName).context().clientListener().port();
    }

    /** Accepts records while retaining their versions, as a conflict-enabled destination does. */
    protected static class TestConflictResolver<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V>, CacheVersionConflictResolver {
        /** Public for test plugins in other packages. */
        public TestConflictResolver() {
            // No-op.
        }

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
