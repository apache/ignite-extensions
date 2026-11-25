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

import org.apache.ignite.IgniteLock;
import org.apache.ignite.IgniteQueue;
import org.apache.ignite.IgniteSemaphore;
import org.apache.ignite.IgniteSet;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.CollectionConfiguration;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.junit.Test;

/** Cluster-to-cluster data-structure value migration tests. */
public class DataStructuresMigrationTest extends AbstractMigrationTest {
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

    /** Data structures migrate even when general cache configuration migration is disabled. */
    @Test
    public void testDataStructuresWithoutCacheMigration() throws Exception {
        checkDataStructures(false, true);
    }

    /** */
    @Test
    public void testSkipDataStructures() throws Exception {
        startClusters();

        src.atomicLong("counter", 42, true);
        src.createCache(new CacheConfiguration<Integer, String>("user-cache")).put(1, "value");

        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.getCacheData().setSkipConflictVersion(true);
        mCfg.getCacheMigration().setMoveDataStructures(false);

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

        mCfg.getCacheData().setSkipConflictVersion(true);
        mCfg.getCacheData().setSkipExpireTime(true);
        mCfg.getCacheData().setBatchSize(10);
        mCfg.getCacheData().setUseDataStreamer(streamer);
        mCfg.getCacheMigration().setNoCacheCreate(noCacheCreate);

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
}
