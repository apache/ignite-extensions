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

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.cache.expiry.CreatedExpiryPolicy;
import javax.cache.expiry.Duration;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.QueryIndex;
import org.apache.ignite.cache.QueryIndexType;
import org.apache.ignite.cache.query.SqlFieldsQuery;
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
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionConflictContext;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersionedEntryEx;
import org.apache.ignite.internal.processors.query.QueryEntityEx;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.PluginContext;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;
import static org.apache.ignite.internal.util.typedef.X.hasCause;
import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.testframework.GridTestUtils.cartesianProduct;
import static org.junit.Assert.assertArrayEquals;

/** Cluster-to-cluster cache data migration tests. */
@RunWith(Parameterized.class)
public class CacheDataMigrationTest extends AbstractMigrationTest {
    /** Whether to configure distinct data center IDs and conflict resolution for repeated migration. */
    private boolean cdcConflictResolver;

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

    /** Configures the selected source or destination storage mode. */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        boolean persistenceEnabled = name.startsWith(SRC) ? !srcInMem : !destInMem;

        cfg.getDataStorageConfiguration().getDefaultDataRegionConfiguration()
            .setPersistenceEnabled(persistenceEnabled);

        if (cdcConflictResolver)
            cfg.setPluginProviders(new CdcConflictResolverPluginProvider(name.startsWith(SRC) ? (byte)1 : (byte)2));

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

    /** */
    @Test
    public void testSimpleMigration() throws Exception {
        startClusters();

        IgniteCache<Integer, Object> mixed = src.createCache(new CacheConfiguration<Integer, Object>("mixed"));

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
                    CacheDataRow srcRow = row(grid(src.affinity(name).mapKeyToNode(i)), name, i);
                    CacheDataRow destRow = row(grid(dest.affinity(copy.getName()).mapKeyToNode(i)), copy.getName(), i);

                    if (destThick)
                        assertEquals(srcRow.expireTime(), destRow.expireTime());
                    else {
                        long expiryDiff = Math.abs(srcRow.expireTime() - destRow.expireTime());

                        assertTrue("Thin destination expiry drifted [source=" + srcRow.expireTime() +
                            ", destination=" + destRow.expireTime() + ']',
                            expiryDiff < TimeUnit.SECONDS.toMillis(1));
                    }

                    assertEquals(srcRow.version().conflictVersion(), destRow.version().conflictVersion());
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
        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("rate-limited"));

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

    /** */
    @Test
    public void testExpiryMigrationWithoutConflictVersions() throws Exception {
        conflictResolver = false;

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("expiry"))
            .withExpiryPolicy(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5)).create());

        for (int key = 0; key < 10; key++)
            cache.put(key, "value");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);

        migrate(srcThick, destThick, mCfg);

        assertEquals(10, dest.cache("expiry").size());

        for (int key = 0; key < 10; key++) {
            CacheDataRow srcRow = row(grid(src.affinity("expiry").mapKeyToNode(key)), "expiry", key);
            CacheDataRow destRow = row(grid(dest.affinity("expiry").mapKeyToNode(key)), "expiry", key);

            if (!srcThick)
                assertEquals(0, destRow.expireTime());
            else if (destThick)
                assertEquals(srcRow.expireTime(), destRow.expireTime());
            else {
                long expiryDiff = Math.abs(srcRow.expireTime() - destRow.expireTime());

                assertTrue("Thin destination expiry drifted [source=" + srcRow.expireTime() +
                    ", destination=" + destRow.expireTime() + ']',
                    expiryDiff < TimeUnit.SECONDS.toMillis(1));
            }

            assertNull(destRow.version().otherClusterVersion());
        }

        if (!srcThick) {
            src.createCache(new CacheConfiguration<Integer, String>("thin-expiry")
                .setGroupName("thin-expiry")).put(1, "value");
            dest.createCache(new CacheConfiguration<Integer, String>("thin-expiry")
                .setGroupName("thin-expiry")
                .setExpiryPolicyFactory(CreatedExpiryPolicy.factoryOf(new Duration(TimeUnit.MINUTES, 5))));

            mCfg = new IgniteToIgniteMigrationConfiguration();

            mCfg.getCacheData().setSkipConflictVersion(true);
            mCfg.getCacheMigration().setNoCacheCreate(true);
            mCfg.getCacheMigration().setCacheGroupNames(List.of("thin-expiry"));

            migrate(srcThick, destThick, mCfg);

            assertEquals("value", dest.cache("thin-expiry").get(1));
            assertTrue(row(grid(dest.affinity("thin-expiry").mapKeyToNode(1)), "thin-expiry", 1).expireTime()
                > System.currentTimeMillis());
        }
    }

    /** Expiry timestamps are not migrated when the skip-expiry option is enabled. */
    @Test
    public void testExpiryMetadataIsSkipped() throws Exception {
        conflictResolver = false;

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

            CacheDataRow srcRow = row(grid(src.affinity("skip-expiry").mapKeyToNode(key)), "skip-expiry", key);
            CacheDataRow destRow = row(grid(dest.affinity("skip-expiry").mapKeyToNode(key)), "skip-expiry", key);

            assertTrue("Source entry should have expiry [key=" + key + ']',
                srcRow.expireTime() > System.currentTimeMillis());
            assertEquals("Destination entry should have no expiry [key=" + key + ']', 0, destRow.expireTime());
        }
    }

    /** Migration scans each source partition on its primary node and distributes reads across source servers. */
    @Test
    public void testPrimaryScanRouting() throws Exception {
        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("routing")
            .setBackups(1));

        for (int key = 0; key < 64; key++)
            cache.put(key, "value");

        Queue<Object> nonPrimary = new ConcurrentLinkedQueue<>();
        AtomicInteger[] reads = {new AtomicInteger(), new AtomicInteger()};

        for (int idx = 0; idx < 2; idx++) {
            IgniteEx node = grid(SRC + "-" + idx);

            AtomicInteger cnt = reads[idx];

            node.events().localListen(evt -> {
                CacheQueryReadEvent<?, ?> read = (CacheQueryReadEvent<?, ?>)evt;

                if ("routing".equals(read.cacheName())) {
                    cnt.incrementAndGet();

                    if (!node.affinity("routing").isPrimary(node.localNode(), read.key()))
                        nonPrimary.add(read.key());
                }

                return true;
            }, EVT_CACHE_QUERY_OBJECT_READ);
        }

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);

        migrate(srcThick, destThick, mCfg);

        assertTrue(nonPrimary.toString(), nonPrimary.isEmpty());
        assertTrue(reads[0].get() > 0);
        assertTrue(reads[1].get() > 0);
        assertEquals(64, reads[0].get() + reads[1].get());
    }

    /** */
    @Test
    public void testParallelReadersAndWriters() throws Exception {
        conflictResolver = false;

        startClusters();

        int cacheCnt = 3;
        int entriesPerCache = 5;

        for (int i = 0; i < cacheCnt; i++) {
            IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<Integer, String>("parallel-" + i));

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

    /** SQL-created cache configuration and table data migrate through thick and thin endpoints. */
    @Test
    public void testSqlConfigurationMigration() throws Exception {
        startClusters();

        sql(src, "CREATE TABLE SQL_CONFIG_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO SQL_CONFIG_TEST VALUES (1, 'one'), (2, 'two')");

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        fields.put("name", String.class.getName());
        fields.put("age", Integer.class.getName());
        fields.put("city", String.class.getName());

        LinkedHashMap<String, Boolean> indexFields = new LinkedHashMap<>();
        indexFields.put("age", true);
        indexFields.put("city", false);

        QueryEntity entity = new QueryEntity().setKeyType(Integer.class.getName()).setValueType(CustomData.class.getName())
            .setTableName("QUERY_ENTITY_MIGRATION").setFields(fields)
            .setAliases(Map.of("name", "NAME", "age", "AGE", "city", "CITY"))
            .setIndexes(List.of(new QueryIndex(indexFields, QueryIndexType.SORTED).setName("QUERY_ENTITY_AGE_CITY_IDX")));

        CustomData value = new CustomData("query-entity", 7, "London");
        src.createCache(new CacheConfiguration<Integer, CustomData>("query-entity-cache")
            .setSqlSchema("PUBLIC").setSqlEscapeAll(true).setQueryEntities(List.of(entity))).put(1, value);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        migrate(srcThick, destThick, mCfg);

        assertEquals(new HashSet<>(sql(src, "SELECT ID, VAL FROM SQL_CONFIG_TEST")),
            new HashSet<>(sql(dest, "SELECT ID, VAL FROM SQL_CONFIG_TEST")));
        assertEquals(value, dest.<Integer, CustomData>cache("query-entity-cache").get(1));

        QueryEntity migratedEntity = (QueryEntity)dest.cache("query-entity-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertEquals(entity.getFields(), migratedEntity.getFields());
        assertEquals(entity.getAliases(), migratedEntity.getAliases());
        assertEquals(entity.getIndexes(), migratedEntity.getIndexes());
        assertEquals(sql(src, "SELECT NAME, AGE, CITY FROM QUERY_ENTITY_MIGRATION"),
            sql(dest, "SELECT NAME, AGE, CITY FROM QUERY_ENTITY_MIGRATION"));
        assertTrue(dest.cacheNames().stream().filter(name -> name.contains("SQL_CONFIG_TEST"))
            .map(name -> dest.cache(name).getConfiguration(CacheConfiguration.class))
            .anyMatch(cacheCfg -> !cacheCfg.getQueryEntities().isEmpty()));
    }

    /** DataStreamer migrates entries when metadata is skipped and rejects unskipped thick-source metadata. */
    @Test
    public void testDataStreamer() throws Exception {
        // DataStreamer destinations must be thick clients.
        Assume.assumeTrue(destThick);

        startClusters();

        IgniteCache<Integer, String> cache = src.createCache(new CacheConfiguration<>("streamer"));

        for (int key = 0; key < 150; key++)
            cache.put(key, "value-" + key);

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setUseDataStreamer(true);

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
            rejectCfg.getCacheMigration().setCacheGroupNames(List.of("metadata"));

            Throwable err = assertThrows(log, () -> {
                migrate(true, true, rejectCfg);
                return null;
            }, IgniteException.class, "Migration worker failed.");

            assertTrue(hasCause(err, "DataStreamer cannot preserve cache entry metadata", Throwable.class));
            assertEquals(0, dest.cache("streamer-metadata").size());
        }
    }

    /** */
    @Test
    public void testMissingConflictResolver() throws Exception {
        // This validates the thick-client conflict-version write path.
        Assume.assumeTrue(srcThick && destThick);

        conflictResolver = false;
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("versions")).put(1, "value");

        Throwable err = assertThrows(
            log,
            () -> {
                migrate(srcThick, destThick, new IgniteToIgniteMigrationConfiguration());
                return null;
            },
            IgniteException.class,
            "Migration worker failed."
        );

        assertTrue(hasCause(err, "Conflict resolution must be configured", Throwable.class));
        assertEquals(0, dest.cache("versions").size());
    }

    /** QueryEntityEx properties survive a thick-client cache configuration migration. */
    @Test
    public void testQueryEntityExMigration() throws Exception {
        Assume.assumeTrue(srcThick && destThick && srcInMem && destInMem);

        startClusters();

        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        fields.put("name", String.class.getName());
        fields.put("age", Integer.class.getName());
        fields.put("city", String.class.getName());

        LinkedHashMap<String, Boolean> indexFields = new LinkedHashMap<>();
        indexFields.put("age", true);
        indexFields.put("city", false);

        QueryEntity entity = new QueryEntity().setKeyType(Integer.class.getName())
            .setValueType(CustomData.class.getName()).setTableName("QUERY_ENTITY_EX_MIGRATION")
            .setFields(fields).setAliases(Map.of("name", "NAME", "age", "AGE", "city", "CITY"))
            .setIndexes(List.of(new QueryIndex(indexFields, QueryIndexType.SORTED).setName("QUERY_ENTITY_EX_IDX")));

        QueryEntityEx srcEntity = new QueryEntityEx(entity);
        srcEntity.setNotNullFields(Set.of("name", "age", "city"));
        srcEntity.setPreserveKeysOrder(true);
        srcEntity.fillAbsentPKsWithDefaults(true);
        srcEntity.sql(false);
        srcEntity.setPrimaryKeyInlineSize(32);

        CustomData value = new CustomData("extended-query-entity", 12, "London");
        src.createCache(new CacheConfiguration<Integer, CustomData>("query-entity-ex-cache")
            .setSqlSchema("PUBLIC").setSqlEscapeAll(true).setQueryEntities(List.of(srcEntity))).put(1, value);

        migrate(srcThick, destThick, new IgniteToIgniteMigrationConfiguration());

        assertEquals(value, dest.<Integer, CustomData>cache("query-entity-ex-cache").get(1));
        QueryEntity migrated = (QueryEntity)dest.cache("query-entity-ex-cache")
            .getConfiguration(CacheConfiguration.class).getQueryEntities().iterator().next();

        assertTrue(migrated instanceof QueryEntityEx);
        QueryEntityEx migratedEx = (QueryEntityEx)migrated;
        assertEquals(srcEntity.getFields(), migratedEx.getFields());
        assertEquals(srcEntity.getAliases(), migratedEx.getAliases());
        assertEquals(srcEntity.getIndexes(), migratedEx.getIndexes());
        assertEquals(srcEntity.getNotNullFields(), migratedEx.getNotNullFields());
        assertEquals(srcEntity.isPreserveKeysOrder(), migratedEx.isPreserveKeysOrder());
        assertEquals(srcEntity.fillAbsentPKsWithDefaults(), migratedEx.fillAbsentPKsWithDefaults());
        assertEquals(srcEntity.sql(), migratedEx.sql());
        assertEquals(srcEntity.getPrimaryKeyInlineSize(), migratedEx.getPrimaryKeyInlineSize());
    }

    /** A repeated migration applies the destination conflict resolver. */
    @Test
    public void testConflictResolverOnRepeatedMigration() throws Exception {
        Assume.assumeTrue(srcThick && destThick);

        cdcConflictResolver = true;
        startClusters();

        IgniteCache<Integer, Integer> srcCache = src.createCache(new CacheConfiguration<>("migration-conflict"));
        srcCache.put(1, 1);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();
        cfg.getCacheMigration().setCreateCacheIfNotExists(true);

        migrate(srcThick, destThick, cfg);

        IgniteCache<Integer, Integer> destCache = dest.cache("migration-conflict");
        assertEquals(Integer.valueOf(1), destCache.get(1));

        srcCache.put(1, 2);
        destCache.put(1, 3);
        migrate(srcThick, destThick, cfg);

        assertEquals(Integer.valueOf(3), destCache.get(1));
    }

    /** Installs a conflict resolver with distinct source and destination data center IDs. */
    private static class CdcConflictResolverPluginProvider extends AbstractTestPluginProvider {
        /** Local data center ID. */
        private final byte dcId;

        /** */
        CdcConflictResolverPluginProvider(byte dcId) {
            this.dcId = dcId;
        }

        /** {@inheritDoc} */
        @Override public String name() {
            return "DataMigrationCdcStyleConflictResolver";
        }

        /** {@inheritDoc} */
        @Override public void start(PluginContext ctx) {
            ((IgniteEx)ctx.grid()).context().cache().context().versions().dataCenterId(dcId);
        }

        /** {@inheritDoc} */
        @SuppressWarnings("unchecked")
        @Override public <T> T createComponent(PluginContext ctx, Class<T> cls) {
            return cls == CacheConflictResolutionManager.class ? (T)new CdcConflictResolutionManager<>(dcId) : null;
        }
    }

    /** Provides a resolver which keeps the larger value for cross-cluster conflicts. */
    private static class CdcConflictResolutionManager<K, V> extends GridCacheManagerAdapter<K, V>
        implements CacheConflictResolutionManager<K, V>, CacheVersionConflictResolver {
        /** Local data center ID. */
        private final byte dcId;

        /** */
        CdcConflictResolutionManager(byte dcId) {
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

    /** Reads a cache row while holding the checkpoint lock. */
    private static CacheDataRow row(IgniteEx node, String name, Object key) throws Exception {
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
}
