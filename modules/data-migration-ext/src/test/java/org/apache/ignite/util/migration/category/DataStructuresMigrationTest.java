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

import java.util.List;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLock;
import org.apache.ignite.IgniteQueue;
import org.apache.ignite.IgniteSemaphore;
import org.apache.ignite.IgniteSet;
import org.apache.ignite.Ignition;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.CollectionConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheConflictResolutionManager;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.DynamicCacheDescriptor;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.persistence.CacheDataRow;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.lang.IgniteCallable;
import org.apache.ignite.plugin.AbstractCachePluginProvider;
import org.apache.ignite.plugin.AbstractTestPluginProvider;
import org.apache.ignite.plugin.CachePluginContext;
import org.apache.ignite.plugin.CachePluginProvider;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.junit.Test;

import static org.apache.ignite.testframework.GridTestUtils.assertThrows;

/** */
public class DataStructuresMigrationTest extends AbstractMigrationTest {
    /** User-cache conflict versions can be preserved without a resolver for data-structure caches. */
    @Test
    public void testDataStructuresWithUserCacheConflictVersions() throws Exception {
        pluginProvider = UserCacheConflictPlugin::new;

        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "value");
        src.atomicLong("counter", 42, true);

        GridCacheVersion srcVer = cacheVersion(src, "user-cache", 1);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        assertFalse(cfg.getCacheData().skipConflictVersion());

        migrate(true, true, cfg);

        assertEquals("value", dest.cache("user-cache").get(1));
        assertEquals(srcVer, cacheVersion(dest, "user-cache", 1));
        assertTrue(dest.cachex("user-cache").context().conflictNeedResolve());
        assertEquals(42, dest.atomicLong("counter", 0, false).get());

        int dataStructureCaches = 0;

        for (DynamicCacheDescriptor desc : dest.context().cache().cacheDescriptors().values()) {
            if (desc.cacheType() == CacheType.DATA_STRUCTURES) {
                dataStructureCaches++;

                assertFalse(dest.context().cache().getOrStartCache(desc.cacheName()).context().conflictNeedResolve());
            }
        }

        assertTrue(dataStructureCaches > 0);
    }

    /** */
    @Test
    public void testDataStructures() throws Exception {
        checkDataStructures(false, false);
    }

    /** */
    @Test
    public void testDataStructuresWithDataStreamer() throws Exception {
        checkDataStructures(true, false);
    }

    /** Data structures do not create missing backing caches when cache creation is disabled. */
    @Test
    public void testDataStructuresWithoutCacheMigration() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCache().setNoCacheCreate(true);
        cfg.getCache().setCacheGroupNames(List.of("unrelated-user-group"));

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "cache creation is disabled");

        assertNull(dest.atomicLong("counter", 0, false));
    }

    /** Different data structures can share an existing destination backing cache. */
    @Test
    public void testDistinctStructuresInExistingCache() throws Exception {
        startClusters();

        src.atomicLong("source", 42, true);
        dest.atomicLong("destination", 99, true);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCache().setNoCacheCreate(true);
        cfg.getCache().setCacheGroupNames(List.of("unrelated-user-group"));

        migrate(true, true, cfg);

        assertEquals(42, dest.atomicLong("source", 0, false).get());
        assertEquals(99, dest.atomicLong("destination", 0, false).get());
    }

    /** Existing named structures are overwritten only when explicitly requested. */
    @Test
    public void testExistingStructureOverwrite() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);
        dest.atomicLong("counter", 99, true);

        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "source");
        dest.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "destination");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCache().setCreateCacheIfNotExists(true);

        // Conflict versions are unrelated to the data-structure validation.
        cfg.getCacheData().setSkipConflictVersion(true);

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "Destination data structure already exists");

        assertEquals(99, dest.atomicLong("counter", 0, false).get());
        assertEquals("destination", dest.cache("user-cache").get(1));

        cfg.setOverwriteDataStructures(true);

        migrate(true, true, cfg);

        assertEquals(42, dest.atomicLong("counter", 0, false).get());
        assertEquals("source", dest.cache("user-cache").get(1));
    }

    /** Existing queues must not be silently overwritten. */
    @Test
    public void testExistingQueue() throws Exception {
        checkExistingCollection(true, false);
    }

    /** Existing sets must not be silently overwritten. */
    @Test
    public void testExistingSet() throws Exception {
        checkExistingCollection(false, false);
    }

    /** DataStreamer also replaces an existing set only after its overwrite configuration is validated. */
    @Test
    public void testExistingSetWithDataStreamer() throws Exception {
        checkExistingCollection(false, true);
    }

    /** Overwrite must not replace a data structure with one of a different type. */
    @Test
    public void testOverwriteDifferentStructureType() throws Exception {
        startClusters();

        src.<String>set("shared", new CollectionConfiguration()).add("source");
        dest.<String>queue("shared", 10, new CollectionConfiguration()).add("destination");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.setOverwriteDataStructures(true);

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "different type");

        assertEquals("destination", dest.<String>queue("shared", 0, null).peek());
    }

    /** Verifies collision detection for collection metadata and backing caches. */
    private void checkExistingCollection(boolean queue, boolean streamer) throws Exception {
        startClusters();

        CollectionConfiguration ccfg = new CollectionConfiguration();

        if (queue) {
            src.<String>queue("shared", 10, ccfg).add("source");
            dest.<String>queue("shared", 10, ccfg).add("destination");
        }
        else {
            src.<String>set("shared", ccfg).add("source");
            dest.<String>set("shared", ccfg).add("destination");
        }

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        assertThrows(log, () -> {
            migrate(true, true, cfg);

            return null;
        }, IgniteException.class, "Destination data structure already exists");

        if (queue)
            assertEquals("destination", dest.<String>queue("shared", 0, null).peek());
        else {
            assertTrue(dest.<String>set("shared", null).contains("destination"));
            assertFalse(dest.<String>set("shared", null).contains("source"));
        }

        cfg.setOverwriteDataStructures(true);

        if (streamer) {
            cfg.getCacheData().setUseDataStreamer(true);
            cfg.getCacheData().setSkipExpireTime(true);

            GridTestUtils.assertThrows(
                log,
                () -> {
                    migrate(true, true, cfg);

                    return null;
                },
                IgniteException.class,
                "Overwriting data structures with DataStreamer requires"
            );

            assertTrue(dest.<String>set("shared", null).contains("destination"));

            cfg.getCacheData().setDataStreamerConfiguration(s -> s.allowOverwrite(true));
        }

        migrate(true, true, cfg);

        if (queue)
            assertEquals("source", dest.<String>queue("shared", 0, null).peek());
        else {
            assertTrue(dest.<String>set("shared", null).contains("source"));
            assertFalse(dest.<String>set("shared", null).contains("destination"));
        }
    }

    /** */
    @Test
    public void testSkipDataStructures() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);

        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "value");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);

        mCfg.setMoveDataStructures(false);

        migrate(true, true, mCfg);

        assertEquals("value", dest.cache("user-cache").get(1));
        assertNull(dest.atomicLong("counter", 0, false));
    }

    /** */
    @Test
    public void testAcquiredLockIsReinitialized() throws Exception {
        startClusters();

        IgniteLock lock = src.reentrantLock("lock", true, true, true);

        lock.lock();

        IgniteToIgniteMigrationConfiguration lockCfg = new IgniteToIgniteMigrationConfiguration();
        lockCfg.getCacheData().setSkipConflictVersion(true);

        migrate(true, true, lockCfg);

        IgniteLock destLock = dest.reentrantLock("lock", true, true, false);

        assertTrue(destLock.tryLock());

        destLock.unlock();

        lock.unlock();
    }

    /** Checks data structures with optional general cache migration disabled. */
    private void checkDataStructures(boolean streamer, boolean noCacheCreate) throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);
        src.atomicSequence("sequence", 100, true);
        src.atomicReference("reference", "value", true);
        src.atomicStamped("stamped", "value", 2, true);
        src.countDownLatch("latch", 3, false, true).countDown();

        IgniteSemaphore semaphore = src.semaphore("semaphore", 4, true, true);

        semaphore.acquire(2);

        src.reentrantLock("lock", true, true, true);

        IgniteSet<String> set = src.set("set", new CollectionConfiguration().setBackups(1));

        IgniteQueue<String> queue = src.queue("queue", 10, new CollectionConfiguration().setBackups(1));

        set.add("item");
        queue.add("first");
        queue.add("second");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(!streamer);
        mCfg.getCacheData().setSkipExpireTime(true);
        mCfg.getCacheData().setBatchSize(10);
        mCfg.getCacheData().setUseDataStreamer(streamer);

        mCfg.getCache().setNoCacheCreate(noCacheCreate);

        if (streamer)
            mCfg.getCacheData().setDataStreamerConfiguration(dataStreamer -> dataStreamer.allowOverwrite(true));

        migrate(true, true, mCfg);

        assertEquals(42, dest.atomicLong("counter", 0, false).get());
        assertTrue(dest.atomicSequence("sequence", 0, false).get() >= 100);
        assertEquals("value", dest.atomicReference("reference", null, false).get());
        assertEquals("value", dest.atomicStamped("stamped", null, null, false).value());
        assertEquals(2, dest.atomicStamped("stamped", null, null, false).stamp());
        assertEquals(2, dest.countDownLatch("latch", 0, false, false).count());
        assertEquals(3, dest.countDownLatch("latch", 0, false, false).initialCount());
        assertEquals(4, dest.semaphore("semaphore", 0, true, false).availablePermits());

        IgniteLock lock = dest.reentrantLock("lock", true, true, false);

        assertTrue(lock.tryLock());

        lock.unlock();

        assertTrue(dest.set("set", null).contains("item"));
        assertEquals("first", dest.queue("queue", 0, null).poll());
        assertEquals("second", dest.queue("queue", 0, null).poll());
    }

    /** Reads the conflict version from the primary server. */
    private static GridCacheVersion cacheVersion(IgniteEx node, String cacheName, Object key) {
        IgniteCallable<GridCacheVersion> readVer = () -> {
            GridCacheContext<?, ?> ctx = ((IgniteEx)Ignition.localIgnite()).cachex(cacheName).context();

            ctx.shared().database().checkpointReadLock();

            try {
                CacheDataRow row = ctx.offheap().read(ctx, ctx.toCacheKeyObject(key));

                return row.version().conflictVersion();
            }
            finally {
                ctx.shared().database().checkpointReadUnlock();
            }
        };

        return node.compute(node.cluster().forNode(node.affinity(cacheName).mapKeyToNode(key))).call(readVer);
    }

    /** Installs conflict resolution only on the user cache, as in a CDC configuration. */
    private static class UserCacheConflictPlugin extends AbstractTestPluginProvider {
        /** {@inheritDoc} */
        @Override public String name() {
            return "UserCacheConflictResolver";
        }

        /** {@inheritDoc} */
        @Override public CachePluginProvider createCacheProvider(CachePluginContext ctx) {
            if (!"user-cache".equals(ctx.igniteCacheConfiguration().getName()))
                return null;

            return new AbstractCachePluginProvider() {
                /** {@inheritDoc} */
                @Override public Object createComponent(Class cls) {
                    return cls == CacheConflictResolutionManager.class ? new TestConflictResolver<>() : null;
                }
            };
        }
    }
}
