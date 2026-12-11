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

package org.apache.ignite.util.migration.category;

import java.net.URLClassLoader;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheQueryReadEvent;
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
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;
import static org.apache.ignite.internal.util.typedef.X.hasCause;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assume.assumeTrue;

/** Cluster-to-cluster cache data migration tests. */
@RunWith(Parameterized.class)
public class CacheDataMigrationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

    /** Whether source cluster uses in-memory storage. */
    @Parameterized.Parameter(2)
    public boolean srcInMem;

    /** Whether destination cluster uses in-memory storage. */
    @Parameterized.Parameter(3)
    public boolean destInMem;

    /** Endpoint and storage pairs. */
    @Parameterized.Parameters(name = "sourceThick={0}, destinationThick={1}, sourceInMem={2}, destinationInMem={3}")
    public static Collection<Object[]> endpoints() {
        return cartesianProduct(
            List.of(false, true),
            List.of(false, true),
            List.of(false, true),
            List.of(false, true)
        );
    }

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Configures the selected source or destination storage mode. */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        boolean persistenceEnabled = name.startsWith(SRC) ? !srcInMem : !destInMem;

        cfg.getDataStorageConfiguration().getDefaultDataRegionConfiguration().setPersistenceEnabled(persistenceEnabled);

        return cfg;
    }

    /** Activates persistent clusters before migration endpoint connections open. */
    @Override protected void startClusters() throws Exception {
        super.startClusters();

        if (!srcInMem)
            src.cluster().state(ClusterState.ACTIVE);

        if (!destInMem)
            dest.cluster().state(ClusterState.ACTIVE);
    }

    /** Tests a write failure stops the cache-data pipeline and preserves the cause. */
    @Test
    public void testWorkerFailureStopsMigration() throws Exception {
        startClusters();

        IgniteCache<Integer, Integer> cache = src.createCache(new CacheConfiguration<Integer, Integer>("worker-failure")
            .setAffinity(new RendezvousAffinityFunction(false, 16)));

        for (int i = 0; i < 100; i++)
            cache.put(i, i);

        RuntimeException failure = new RuntimeException("Simulated cache write failure");
        IgniteMigrationConsumer<?> dest = destinationEndpoint(destThick);

        IgniteMigrationConsumer<Object> receiver = new IgniteMigrationConsumer<>() {
            @Override public Object origin() {
                return this;
            }

            @Override public void connect() {
                dest.connect();
            }

            @Override public void close() {
                dest.close();
            }

            @Override public <ENTITY> void accept(IgniteMigrationCategory category, ENTITY entity) {
                if (category == IgniteMigrationCategory.CACHE_ENTRY)
                    throw failure;

                dest.accept(category, entity);
            }

            @Override public boolean supports(IgniteMigrationCategory category) {
                return dest.supports(category);
            }
        };

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCacheData().setReadThreads(2);
        cfg.getCacheData().setQueueCapacity(1);

        Throwable err = assertThrows(
            log,
            () -> {
                migrate(srcThick, receiver, cfg);

                return null;
            }, IgniteException.class, "Migration worker failed.");

        assertTrue(hasCause(err, "Simulated cache write failure", RuntimeException.class));
    }

    /** Destroying the source cache during transfer makes a reader fail and stops the pipeline. */
    @Test
    public void testReadFailureStopsMigration() throws Exception {
        startClusters();

        IgniteCache<Integer, Integer> cache = src.createCache(new CacheConfiguration<Integer, Integer>("read-failure")
            .setAffinity(new RendezvousAffinityFunction(false, 16)));

        for (int i = 0; i < 100; i++)
            cache.put(i, i);

        IgniteMigrationConsumer<?> dest = destinationEndpoint(destThick);

        IgniteMigrationConsumer<Object> receiver = new IgniteMigrationConsumer<>() {
            @Override public Object origin() {
                return this;
            }

            @Override public void connect() {
                dest.connect();
            }

            @Override public void close() {
                dest.close();
            }

            @Override public <ENTITY> void accept(IgniteMigrationCategory category, ENTITY entity) {
                if (category == IgniteMigrationCategory.CACHE_ENTRY)
                    src.destroyCache("read-failure");
                else
                    dest.accept(category, entity);
            }

            @Override public boolean supports(IgniteMigrationCategory category) {
                return dest.supports(category);
            }
        };

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCacheData().setReadThreads(2);
        cfg.getCacheData().setQueueCapacity(1);

        assertThrows(
            log,
            () -> {
                migrate(srcThick, receiver, cfg);

                return null;
            },
            IgniteException.class,
            "Migration worker failed."
        );
    }

    /** */
    @Test
    public void testSimpleMigration() throws Exception {
        startClusters();

        IgniteCache<Integer, Object> mixed = src.createCache(new CacheConfiguration<>("mixed"));

        mixed.put(1, 10);
        mixed.put(2, 20);

        CustomData person = new CustomData("Alice", 30, "London");

        mixed.put(3, person);

        UUID id = UUID.randomUUID();

        byte[] bytes = {1, 2, 3};

        mixed.put(4, id);
        mixed.put(5, bytes);

        IgniteCache<String, String> strings = src.createCache(new CacheConfiguration<String, String>("strings"));

        strings.put("first", "hello");
        strings.put("second", "world");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        IgniteCache<Integer, Object> mixedCopy = dest.cache("mixed");
        IgniteCache<String, String> stringsCopy = dest.cache("strings");

        assertEquals(5, mixedCopy.size());
        assertEquals(10, mixedCopy.get(1));
        assertEquals(20, mixedCopy.get(2));
        assertEquals(id, mixedCopy.get(4));
        assertArrayEquals(bytes, (byte[])mixedCopy.get(5));

        assertEquals(2, stringsCopy.size());
        assertEquals("hello", stringsCopy.get("first"));
        assertEquals("world", stringsCopy.get("second"));
        assertEquals(person, mixedCopy.get(3));
    }

    /** Thick and thin readers migrate caches with different partition counts, including a sparse backed-up cache. */
    @Test
    public void testPartitionScanAcrossCachePartitionCounts() throws Exception {
        // Run in memory to speed up the test: partition scheduling depends on affinity and source client type, not persistence.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        CacheConfiguration<Integer, Integer> cfg = new CacheConfiguration<Integer, Integer>("partition-scan")
            .setAffinity(new RendezvousAffinityFunction(false, 32))
            .setBackups(1);

        IgniteCache<Integer, Integer> cache = src.createCache(cfg);

        IgniteCache<Integer, Integer> sparse = src.createCache(new CacheConfiguration<Integer, Integer>("partition-sparse")
            .setAffinity(new RendezvousAffinityFunction(false, 64))
            .setBackups(1));

        for (int i = 0; i < 500; i++)
            cache.put(i, i * 2);

        for (int i = 0; i < 17; i++)
            sparse.put(i, i * 3);

        IgniteToIgniteMigrationConfiguration migration = new IgniteToIgniteMigrationConfiguration();

        migration.getCacheData().setReadThreads(4);
        migration.getCacheData().setWriteThreads(2);
        migration.getCacheData().setBatchSize(16);
        migration.getCacheData().setSkipConflictVersion(true);

        migrate(srcThick, destThick, migration);

        IgniteCache<Integer, Integer> copy = dest.cache("partition-scan");

        assertEquals(500, copy.size());

        for (int i = 0; i < 500; i++)
            assertEquals(Integer.valueOf(i * 2), copy.get(i));

        IgniteCache<Integer, Integer> sparseCopy = dest.cache("partition-sparse");

        assertEquals(17, sparseCopy.size());

        for (int i = 0; i < 17; i++)
            assertEquals(Integer.valueOf(i * 3), sparseCopy.get(i));
    }

    /** */
    @Test
    public void testBinaryMetadataExpiryAndVersions() throws Exception {
        startClusters();

        for (CacheAtomicityMode mode : CacheAtomicityMode.values()) {
            String name = "records-" + mode;

            CacheConfiguration<Integer, CustomData> cacheCfg = new CacheConfiguration<Integer, CustomData>(name)
                .setAtomicityMode(mode)
                .setBackups(1)
                .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)));

            IgniteCache<Integer, CustomData> cache = src.createCache(cacheCfg);

            for (int i = 0; i < 40; i++)
                cache.put(i, new CustomData("value-" + i, i, "London"));
        }

        migrate(srcThick, destThick, new IgniteToIgniteMigrationConfiguration());

        for (CacheAtomicityMode mode : CacheAtomicityMode.values()) {
            String name = "records-" + mode;

            IgniteCache<Integer, CustomData> copy = dest.cache(name);

            assertEquals(40, copy.size());

            for (int i = 0; i < 40; i++) {
                assertEquals(new CustomData("value-" + i, i, "London"), copy.get(i));

                if (srcThick) {
                    T2<Long, GridCacheVersion> srcRow = row(src, name, i);
                    T2<Long, GridCacheVersion> destRow = row(dest, copy.getName(), i);

                    if (destThick)
                        assertEquals(srcRow.get1(), destRow.get1());
                    else {
                        long expiryDiff = Math.abs(srcRow.get1() - destRow.get1());

                        assertTrue("Thin destination expiry drifted [source=" + srcRow.get1() +
                            ", destination=" + destRow.get1() + ']',
                            expiryDiff < TimeUnit.SECONDS.toMillis(1));
                    }

                    assertEquals(srcRow.get2(), destRow.get2());
                }
            }
        }

        assertNotNull(dest.binary().type(CustomData.class.getName()));

        BinaryType srcType = src.binary().type(CustomData.class.getName());
        BinaryType destType = dest.binary().type(CustomData.class.getName());

        assertEquals(srcType.typeId(), destType.typeId());
        assertEquals(srcType.fieldNames(), destType.fieldNames());

        assertEquals(src.context().cacheObjects().binaryContext().metadata0(srcType.typeId()).schemaIds(),
            dest.context().cacheObjects().binaryContext().metadata0(destType.typeId()).schemaIds());
    }

    /** */
    @Test
    public void testReadWriteRateLimits() throws Exception {
        // Run in memory to speed up the test and keep storage I/O from obscuring the rate limiters.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("rate-limited")
            .setAffinity(new RendezvousAffinityFunction(false, 16)));

        for (int key = 0; key < 4; key++)
            cache.put(key, "value-" + key);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setBatchSize(1);
        mCfg.getCacheData().setReadThreads(1);
        mCfg.getCacheData().setWriteThreads(1);
        mCfg.getCacheData().setReadLimitInSec(4);
        mCfg.getCacheData().setWriteLimitInSec(4);
        mCfg.getCacheData().setSkipConflictVersion(true);

        long start = System.nanoTime();

        migrate(srcThick, destThick, mCfg);

        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertTrue("Rate limits should throttle the transfer [elapsedMs=" + elapsedMs + ']', elapsedMs >= 500);
        assertEquals(4, dest.cache("rate-limited").size());
    }

    /** Expiry timestamps are not migrated when the skip-expiry option is enabled. */
    @Test
    public void testExpiryMetadataIsSkipped() throws Exception {
        // Run in memory to speed up the test: skip-expiry write paths depend on client types, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("skip-expiry"))
            .withExpiryPolicy(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)).create());

        for (int key = 0; key < 10; key++)
            cache.put(key, "value-" + key);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);
        mCfg.getCacheData().setSkipExpireTime(true);

        migrate(srcThick, destThick, mCfg);

        IgniteCache<Integer, String> migrated = dest.cache("skip-expiry");

        assertEquals(10, migrated.size());

        for (int key = 0; key < 10; key++) {
            assertEquals("value-" + key, migrated.get(key));

            T2<Long, GridCacheVersion> srcRow = row(src, "skip-expiry", key);
            T2<Long, GridCacheVersion> destRow = row(dest, "skip-expiry", key);

            assertTrue("Source entry should have expiry [key=" + key + ']', srcRow.get1() > System.currentTimeMillis());
            assertEquals("Destination entry should have no expiry [key=" + key + ']', 0L, (long)destRow.get1());
        }
    }

    /** Migration scans each source partition on its primary node and distributes reads across source servers. */
    @Test
    public void testPrimaryScanRouting() throws Exception {
        // Run in memory to speed up the test: primary scan routing depends on affinity and client type, not persistence.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("routing")
            .setBackups(1));

        for (int key = 0; key < 64; key++)
            cache.put(key, "value");

        Queue<Object> nonPrimary = new ConcurrentLinkedQueue<>();
        Map<UUID, AtomicInteger> reads = new ConcurrentHashMap<>();

        CountDownLatch readLatch = new CountDownLatch(64);

        UUID lsnrId = src.events().remoteListen(1, 0, false, (nodeId, evt) -> {
            CacheQueryReadEvent<?, ?> read = (CacheQueryReadEvent<?, ?>)evt;

            if ("routing".equals(read.cacheName())) {
                reads.computeIfAbsent(nodeId, id -> new AtomicInteger()).incrementAndGet();

                ClusterNode node = src.cluster().node(nodeId);

                if (node == null || !src.affinity("routing").isPrimary(node, read.key()))
                    nonPrimary.add(read.key());

                readLatch.countDown();
            }

            return true;
        }, null, EVT_CACHE_QUERY_OBJECT_READ);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);

        try {
            migrate(srcThick, destThick, mCfg);

            assertTrue("Timed out waiting for cache query read events", readLatch.await(10, TimeUnit.SECONDS));
        }
        finally {
            src.events().stopRemoteListen(lsnrId);
        }

        assertTrue(nonPrimary.toString(), nonPrimary.isEmpty());
        assertEquals(2, reads.size());

        for (AtomicInteger readCnt : reads.values())
            assertTrue(readCnt.get() > 0);

        assertEquals(64, reads.values().stream().mapToInt(AtomicInteger::get).sum());
    }

    /** */
    @Test
    public void testParallelReadersAndWriters() throws Exception {
        // Run in memory to speed up the test and keep persistent-storage I/O from obscuring pipeline concurrency.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        int cacheCnt = 3;
        int entriesPerCache = 5;

        for (int i = 0; i < cacheCnt; i++) {
            IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("parallel-" + i)
                .setAffinity(new RendezvousAffinityFunction(false, 16)));

            for (int j = 0; j < entriesPerCache; j++) {
                int key = i * entriesPerCache + j;

                cache.put(key, "value-" + key);
            }
        }

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setReadThreads(cacheCnt);
        mCfg.getCacheData().setWriteThreads(cacheCnt);
        mCfg.getCacheData().setBatchSize(3);
        mCfg.getCacheData().setSkipConflictVersion(srcThick);

        migrate(srcThick, destThick, mCfg);

        for (int i = 0; i < cacheCnt; i++) {
            IgniteCache<Integer, String> cache = dest.cache("parallel-" + i);

            assertEquals(entriesPerCache, cache.size());

            for (int j = 0; j < entriesPerCache; j++) {
                int key = i * entriesPerCache + j;

                assertEquals("value-" + key, cache.get(key));
            }
        }
    }

    /** */
    @Test
    public void testSqlConfigurationMigration() throws Exception {
        // Run in memory to speed up the test: SQL configuration transfer depends on client APIs, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        sql(src, "CREATE TABLE SQL_CONFIG_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO SQL_CONFIG_TEST VALUES (1, 'one'), (2, 'two')");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        assertEquals(
            new HashSet<>(sql(src, "SELECT ID, VAL FROM SQL_CONFIG_TEST")),
            new HashSet<>(sql(dest, "SELECT ID, VAL FROM SQL_CONFIG_TEST"))
        );

        assertTrue(dest.cacheNames().stream().filter(name -> name.contains("SQL_CONFIG_TEST"))
            .map(name -> dest.cache(name).getConfiguration(CacheConfiguration.class))
            .anyMatch(cacheCfg -> !cacheCfg.getQueryEntities().isEmpty()));
    }

    /** */
    @Test
    public void testDataStreamer() throws Exception {
        // Run in memory to speed up the test: DataStreamer API and metadata handling do not depend on storage mode.
        assumeTrue(srcInMem && destInMem);
        assumeTrue(destThick);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<>("streamer"));

        for (int key = 0; key < 150; key++)
            cache.put(key, "value-" + key);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setUseDataStreamer(true);
        // Thick sources expose expiry, which DataStreamer cannot preserve; thin sources do not expose it.
        mCfg.getCacheData().setSkipExpireTime(srcThick);

        if (srcThick)
            mCfg.getCacheData().setSkipConflictVersion(true);

        migrate(srcThick, destThick, mCfg);

        assertEquals(150, dest.cache("streamer").size());

        for (int key = 0; key < 150; key++)
            assertEquals("value-" + key, dest.cache("streamer").get(key));

        if (srcThick) {
            src.createCache(new CacheConfiguration<Integer, String>("streamer-metadata").setGroupName("metadata"))
                .put(1, "value");

            IgniteToIgniteMigrationConfiguration rejectCfg = new IgniteToIgniteMigrationConfiguration();

            rejectCfg.getCacheData().setUseDataStreamer(true);
            // Skip expiry so this scenario reaches the conflict-version validation.
            rejectCfg.getCacheData().setSkipExpireTime(true);
            rejectCfg.getCache().setCacheGroupNames(List.of("metadata"));

            Throwable err = assertThrows(
                log,
                () -> {
                    migrate(true, true, rejectCfg);
                    return null;
                },
                IgniteException.class,
                "DataStreamer cannot preserve cache entry conflict versions"
            );

            assertTrue(hasCause(err, "DataStreamer cannot preserve cache entry conflict versions", Throwable.class));
            assertEquals(0, dest.cache("streamer-metadata").size());
        }
    }

    /** DataStreamer overwrite can transfer binary objects without their Java classes on destination servers. */
    @Test
    public void testDataStreamerOverwriteWithoutValueClass() throws Exception {
        // DataStreamer requires a thick destination; binary handling does not depend on persistence.
        assumeTrue(srcInMem && destInMem && destThick);

        startClusters();

        String typeName = "migration.unavailable.Value";

        assertThrows(log, () -> Class.forName(typeName), ClassNotFoundException.class, typeName);

        CacheConfiguration<Integer, Object> cacheCfg = new CacheConfiguration<Integer, Object>("streamer-binary")
            .setAffinity(new RendezvousAffinityFunction(false, 16));

        IgniteCache<Integer, Object> cache = src.createCache(cacheCfg);

        // The precompiled fixture is outside the normal classpath root so destination servers cannot load it.
        try (URLClassLoader ldr = new URLClassLoader(new java.net.URL[] {getClass().getResource("/migration/isolated/")}, null)) {
            Class<?> cls = ldr.loadClass(typeName);

            Object val = cls.getConstructor(String.class).newInstance("source");

            cache.put(1, val);
        }

        dest.createCache(new CacheConfiguration<>(cacheCfg)).put(1, "previous");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCache().setCreateCacheIfNotExists(true);
        cfg.getCacheData().setUseDataStreamer(true);
        // DataStreamer cannot preserve expiry; thick sources require it to be explicitly skipped.
        cfg.getCacheData().setSkipExpireTime(true);
        cfg.getCacheData().setSkipConflictVersion(true);
        cfg.getCacheData().setDataStreamerConfiguration(streamer -> streamer.allowOverwrite(true));

        migrate(srcThick, true, cfg);

        Collection<Boolean> clsAvailable = dest.compute(dest.cluster().forServers()).broadcast((IgniteCallable<Boolean>)() -> {
            try {
                Class.forName(typeName);

                return true;
            }
            catch (ClassNotFoundException ignored) {
                return false;
            }
        });

        assertEquals(CLUSTER_NODES, clsAvailable.size());
        assertFalse("Value class must be absent on every destination server", clsAvailable.contains(true));

        BinaryObject migrated = dest.cache("streamer-binary").<Integer, BinaryObject>withKeepBinary().get(1);

        assertEquals(typeName, migrated.type().typeName());
        assertEquals("source", migrated.field("value"));
    }

    /** */
    @Test
    public void testMissingConflictResolver() throws Exception {
        // Run in memory to speed up the test: resolver configuration is independent of storage mode.
        assumeTrue(srcInMem && destInMem);
        // This validates the thick-client conflict-version write path.
        assumeTrue(srcThick && destThick);

        pluginProvider = null;

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("versions")).put(1, "value");

        Throwable err = assertThrows(
            log,
            () -> {
                migrate(srcThick, destThick, new IgniteToIgniteMigrationConfiguration());
                return null;
            },
            IgniteException.class,
            "Conflict resolution must be configured"
        );

        assertTrue(hasCause(err, "Conflict resolution must be configured", Throwable.class));
        assertEquals(0, dest.cache("versions").size());
    }

    /** Empty source caches do not need conflict resolution or conflict-aware DataStreamer writes. */
    @Test
    public void testEmptyCacheWithoutConflictResolver() throws Exception {
        // Resolver validation requires thick endpoints and does not depend on the clusters' storage mode.
        assumeTrue(srcInMem && destInMem && srcThick && destThick);

        pluginProvider = null;

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("empty-versions"));

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        migrate(true, true, cfg);

        assertEquals(0, dest.cache("empty-versions").size());

        cfg.getCache().setCreateCacheIfNotExists(true);
        cfg.getCacheData().setUseDataStreamer(true);
        // Test empty-cache conflict-version handling independently of the expiry validation.
        cfg.getCacheData().setSkipExpireTime(true);

        migrate(true, true, cfg);

        assertEquals(0, dest.cache("empty-versions").size());
    }

    /** DataStreamer rejects expiry preservation before creating caches or writing entries. */
    @Test
    public void testDataStreamerExpiryValidation() throws Exception {
        // DataStreamer requires a thick destination; only a thick source exposes expiry. Storage mode does not affect validation.
        assumeTrue(srcInMem && destInMem && srcThick && destThick);

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("expiry-validation"))
            .withExpiryPolicy(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)).create())
            .put(1, "value");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCacheData().setUseDataStreamer(true);
        cfg.getCacheData().setSkipConflictVersion(true);

        GridTestUtils.assertThrows(
            log,
            () -> {
                migrate(true, true, cfg);

                return null;
            },
            IgniteException.class,
            "DataStreamer cannot preserve source expiration times"
        );

        assertNull(dest.cache("expiry-validation"));
    }

    /** */
    @Test
    public void testQueryEntityMigration() throws Exception {
        // Run in memory to speed up the test: query-entity conversion depends on client APIs, not storage mode.
        assumeTrue(srcInMem && destInMem);

        startClusters();

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();

        fields.put("name", String.class.getName());
        fields.put("age", Integer.class.getName());
        fields.put("city", String.class.getName());

        LinkedHashMap<String, Boolean> idxFields = new LinkedHashMap<>();

        idxFields.put("age", true);
        idxFields.put("city", false);

        QueryEntity entity = new QueryEntity().setKeyType(Integer.class.getName()).setValueType(CustomData.class.getName())
            .setTableName("TEST_TABLE").setFields(fields)
            .setAliases(Map.of("name", "NAME", "age", "AGE", "city", "CITY"))
            .setIndexes(List.of(new QueryIndex(idxFields, QueryIndexType.SORTED).setName("QUERY_ENTITY_AGE_CITY_IDX")));

        CustomData val = new CustomData("query-entity", 7, "London");

        src.createCache(new CacheConfiguration<Integer, CustomData>("query-entity-cache")
            .setSqlSchema("PUBLIC").setSqlEscapeAll(true).setQueryEntities(List.of(entity))).put(1, val);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        assertEquals(val, dest.<Integer, CustomData>cache("query-entity-cache").get(1));

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertEquals(entity.getFields(), migratedEntity.getFields());
        assertEquals(entity.getAliases(), migratedEntity.getAliases());

        // TODO: Remove this condition after https://issues.apache.org/jira/browse/IGNITE-29377
        if (srcThick && destThick)
            assertEquals(entity.getIndexes(), migratedEntity.getIndexes());
    }

    /** A repeated migration applies the destination conflict resolver. */
    @Test
    public void testConflictResolverOnRepeatedMigration() throws Exception {
        // Run in memory to speed up the test: conflict resolution during writes does not require persistent storage.
        assumeTrue(srcInMem && destInMem);
        assumeTrue(srcThick && destThick);

        pluginProvider = TestConflictResolverPluginProvider::new;

        startClusters();

        IgniteCache<Integer, Integer> srcCache = src.createCache(new CacheConfiguration<>("migration-conflict"));
        srcCache.put(1, 1);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCache().setCreateCacheIfNotExists(true);

        migrate(srcThick, destThick, cfg);

        IgniteCache<Integer, Integer> destCache = dest.cache("migration-conflict");

        assertEquals(1, (int)destCache.get(1));

        srcCache.put(1, 2);
        destCache.put(1, 3);

        migrate(srcThick, destThick, cfg);

        assertEquals(3, (int)destCache.get(1));
    }

    /** Reads a cache row while holding the checkpoint lock. */
    private static T2<Long, GridCacheVersion> row(IgniteEx client, String name, Object key) {
        return client.compute(client.cluster().forNode(client.affinity(name).mapKeyToNode(key)))
            .call((IgniteCallable<T2<Long, GridCacheVersion>>)() -> {
                CacheDataRow row = localRow((IgniteEx)org.apache.ignite.Ignition.localIgnite(), name, key);

                return new T2<>(row.expireTime(), row.version().conflictVersion());
            });
    }

    /** Reads a cache row while holding the checkpoint lock on its owning node. */
    private static CacheDataRow localRow(IgniteEx node, String name, Object key) throws Exception {
        GridCacheContext<Object, Object> ctx = node.cachex(name).context();

        ctx.shared().database().checkpointReadLock();

        try {
            return ctx.offheap().read(ctx, ctx.toCacheKeyObject(key));
        }
        finally {
            ctx.shared().database().checkpointReadUnlock();
        }
    }

    /** Executes SQL against the PUBLIC schema. */
    private static List<List<?>> sql(IgniteEx node, String sql) {
        return node.context().query().querySqlFields(new SqlFieldsQuery(sql).setSchema("PUBLIC"), false).getAll();
    }

    /** Installs a conflict resolver with distinct source and destination data center IDs. */
    private static class TestConflictResolverPluginProvider extends AbstractTestPluginProvider {
        /** {@inheritDoc} */
        @Override public String name() {
            return "TestConflictResolver";
        }

        /** {@inheritDoc} */
        @SuppressWarnings("unchecked")
        @Override public <T> T createComponent(PluginContext ctx, Class<T> cls) {
            return cls == CacheConflictResolutionManager.class ? (T)new CdcConflictResolutionManager<>(dcId(ctx.grid().name())) : null;
        }

        /**
         * @param name Ignite name.
         * @return Datacenter id.
         */
        private static byte dcId(String name) {
            return name.startsWith(SRC) ? (byte)1 : (byte)2;
        }
    }

    /** Provides a resolver which keeps the larger value for cross-cluster conflicts. */
    private static class CdcConflictResolutionManager<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V>, CacheVersionConflictResolver {
        /** Local data center ID. */
        private final byte dcId;

        /** */
        private CdcConflictResolutionManager(byte dcId) {
            this.dcId = dcId;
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

            boolean useNew = newEntry.dataCenterId() == dcId || oldEntry.isStartVersion() ||
                (oldEntry.dataCenterId() == newEntry.dataCenterId()
                    ? newEntry.version().compareTo(oldEntry.version()) > 0
                    : (Integer)newEntry.value(ctx) > (Integer)oldEntry.value(ctx));

            if (useNew)
                res.useNew();
            else
                res.useOld();

            return res;
        }
    }
}
