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

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheEvent;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.events.Event;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.lang.IgnitePredicate;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.junit.Test;

import static org.apache.ignite.events.EventType.EVT_CACHE_OBJECT_PUT;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;

/** Migration behavior when a source or destination cluster topology changes mid-transfer. */
public class CacheTopologyChangeMigrationTest extends AbstractMigrationTest {
    /** Number of cache entries used in topology-change scenarios. */
    private static final int ENTRY_COUNT = 256;

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return true;
    }

    /** Enables cache-put events for synchronizing destination-node departure. */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        return super.getConfiguration(name).setIncludeEventTypes(EVT_CACHE_QUERY_OBJECT_READ, EVT_CACHE_OBJECT_PUT);
    }

    /** A source node can join while partition scans are in progress. */
    @Test
    public void testSourceNodeJoinsDuringMigration() throws Exception {
        startClusters();

        createAndFillSourceCache();

        CountDownLatch firstRead = new CountDownLatch(1);

        UUID listenId = listenForReads(src, null, firstRead);

        IgniteEx extra = null;

        IgniteInternalFuture<?> migration = startMigration(throttledMigration(30));

        try {
            assertTrue("Source scan did not start", firstRead.await(20, TimeUnit.SECONDS));

            extra = startExtraServer(SRC);

            assertTrue("Source node did not join", awaitServerCount(src, 3));
            assertFalse("Migration finished before the source node joined", migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedEntries();
        }
        finally {
            cleanup(migration, src, listenId, extra);
        }
    }

    /** A destination node can join while cache entries are being written. */
    @Test
    public void testDestinationNodeJoinsDuringMigration() throws Exception {
        startClusters();

        createAndFillSourceCache();

        CountDownLatch firstRead = new CountDownLatch(1);

        UUID listenId = listenForReads(src, null, firstRead);

        IgniteEx extra = null;

        IgniteInternalFuture<?> migration = startMigration(throttledMigration(30));

        try {
            assertTrue("Source scan did not start", firstRead.await(20, TimeUnit.SECONDS));

            extra = startExtraServer(DEST);

            assertTrue("Destination node did not join", awaitServerCount(dest, 3));
            assertFalse("Migration finished before the destination node joined", migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedEntries();
        }
        finally {
            cleanup(migration, src, listenId, extra);
        }
    }

    /** Source partition scans continue on surviving nodes after their primary leaves. */
    @Test
    public void testSourceNodeLeavesDuringMigration() throws Exception {
        startClusters();

        IgniteEx extra = startExtraServer(SRC);

        IgniteCache<Integer, Integer> srcCache = src.createCache(cacheConfiguration());

        int partition = primaryPartition(src, extra.localNode().id());

        List<Integer> keys = populatePartition(srcCache, src.affinity("testCache"), partition, 2048);

        CountDownLatch readFromExtra = new CountDownLatch(1);

        UUID listenId = listenForReads(src, extra.localNode().id(), readFromExtra);

        IgniteInternalFuture<?> migration = startMigration(throttledMigration(100));

        try {
            assertTrue("Partition scan did not reach the source node", readFromExtra.await(30, TimeUnit.SECONDS));

            extra.close();

            assertTrue("Source node did not leave", awaitServerCount(src, 2));
            assertFalse("Migration finished before the source node left", migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedKeys(keys);
        }
        finally {
            cleanup(migration, src, listenId, null);
        }
    }

    /** Destination writes continue on surviving nodes after their primary leaves. */
    @Test
    public void testDestinationNodeLeavesDuringMigration() throws Exception {
        startClusters();

        IgniteEx extra = startExtraServer(DEST);

        dest.createCache(cacheConfiguration());

        int partition = primaryPartition(dest, extra.localNode().id());

        IgniteCache<Integer, Integer> srcCache = src.createCache(cacheConfiguration());

        List<Integer> keys = populatePartition(srcCache, src.affinity("testCache"), partition, ENTRY_COUNT);

        CountDownLatch firstRead = new CountDownLatch(1);

        UUID readListenId = listenForReads(src, null, firstRead);

        CountDownLatch putOnExtra = new CountDownLatch(1);
        CountDownLatch extraStopped = new CountDownLatch(1);

        AtomicBoolean stopStarted = new AtomicBoolean();

        AtomicReference<Throwable> stopError = new AtomicReference<>();

        IgnitePredicate<Event> putListener = evt -> {
            if (evt instanceof CacheEvent cacheEvt && "testCache".equals(cacheEvt.cacheName()) &&
                stopStarted.compareAndSet(false, true)) {
                Thread stopper = new Thread(() -> {
                    try {
                        putOnExtra.countDown();

                        extra.close();
                    }
                    catch (Throwable e) {
                        stopError.set(e);
                    }
                    finally {
                        extraStopped.countDown();
                    }
                }, "migration-test-dest-node-stop");

                stopper.start();
            }

            return true;
        };

        extra.events().localListen(putListener, EVT_CACHE_OBJECT_PUT);

        IgniteInternalFuture<?> migration = startMigration(throttledMigration(30));

        try {
            assertTrue("Source scan did not start", firstRead.await(20, TimeUnit.SECONDS));
            assertTrue("No destination write reached the departing node", putOnExtra.await(20, TimeUnit.SECONDS));
            assertTrue("Destination node did not stop", extraStopped.await(20, TimeUnit.SECONDS));

            assertTrue("Destination node did not leave", awaitServerCount(dest, 2));
            assertFalse("Migration finished before the destination node left", migration.isDone());

            if (stopError.get() != null)
                throw new AssertionError("Failed to stop the destination node", stopError.get());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedKeys(keys);
        }
        finally {
            cleanup(migration, src, readListenId, null);

            if (!stopStarted.get())
                extra.close();
        }
    }

    /** */
    private void createAndFillSourceCache() {
        src.createCache(cacheConfiguration());

        try (IgniteDataStreamer<Integer, Integer> streamer = src.dataStreamer("testCache")) {
            for (int i = 0; i < ENTRY_COUNT; i++)
                streamer.addData(i, i);
        }
    }

    /** Adds keys assigned to one selected partition. */
    private static List<Integer> populatePartition(IgniteCache<Integer, Integer> cache, Affinity<Integer> aff, int partition, int cnt) {
        List<Integer> keys = new ArrayList<>(cnt);

        for (int key = 0; keys.size() < cnt; key++) {
            if (aff.partition(key) == partition) {
                cache.put(key, key);

                keys.add(key);
            }
        }

        return keys;
    }

    /** @return Test cache configuration. */
    private static CacheConfiguration<Integer, Integer> cacheConfiguration() {
        return new CacheConfiguration<Integer, Integer>("testCache")
            .setAffinity(new RendezvousAffinityFunction(false, 32))
            .setBackups(1);
    }

    /** @return Partition whose primary is the supplied node. */
    private static int primaryPartition(IgniteEx cluster, UUID nodeId) {
        Affinity<?> aff = cluster.affinity("testCache");

        for (int part = 0; part < aff.partitions(); part++) {
            if (nodeId.equals(aff.mapPartitionToNode(part).id()))
                return part;
        }

        throw new AssertionError("No primary partition assigned to node [nodeId=" + nodeId + "].");
    }

    /** Starts a migration with enough throttling. */
    private static IgniteToIgniteMigrationConfiguration throttledMigration(int limit) {
        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getCacheData().setReadThreads(1);
        cfg.getCacheData().setWriteThreads(1);
        cfg.getCacheData().setBatchSize(1);
        cfg.getCacheData().setReadLimitInSec(limit);
        cfg.getCacheData().setWriteLimitInSec(limit);
        cfg.getCacheData().setSkipConflictVersion(true);
        cfg.getCacheData().setSkipExpireTime(true);
        cfg.getCacheMigration().setCreateCacheIfNotExists(true);

        return cfg;
    }

    /** Starts a migration in a worker thread. */
    private IgniteInternalFuture<?> startMigration(IgniteToIgniteMigrationConfiguration cfg) {
        return GridTestUtils.runAsync(() -> {
            migrate(true, true, cfg);

            return null;
        });
    }

    /** Listens for source scan events, optionally restricting the source node. */
    private static UUID listenForReads(IgniteEx cluster, UUID nodeId, CountDownLatch latch) {
        return cluster.events().remoteListen(1, 0, false, (eventNodeId, event) -> {
            CacheQueryReadEvent<?, ?> read = (CacheQueryReadEvent<?, ?>)event;

            if ("testCache".equals(read.cacheName()) && (nodeId == null || nodeId.equals(eventNodeId)))
                latch.countDown();

            return true;
        }, null, EVT_CACHE_QUERY_OBJECT_READ);
    }

    /** Starts another server in the requested cluster. */
    private IgniteEx startExtraServer(String clusterName) throws Exception {
        String name = clusterName + "-topology-extra";

        IgniteConfiguration cfg = getConfiguration(name).setClientMode(false).setIgniteInstanceName(name);

        IgniteEx extra = (IgniteEx)Ignition.start(cfg);

        IgniteEx cluster = SRC.equals(clusterName) ? src : dest;

        assertTrue("Extra server did not join [cluster=" + clusterName + ']', awaitServerCount(cluster, 3));

        return extra;
    }

    /** @return Whether the cluster currently has the expected server count. */
    private boolean awaitServerCount(IgniteEx cluster, int cnt) throws Exception {
        return GridTestUtils.waitForCondition(() -> cluster.cluster().forServers().nodes().size() == cnt, getTestTimeout());
    }

    /** Verifies successful completion and copied entries. */
    private void assertMigratedEntries() {
        IgniteCache<Integer, Integer> migrated = dest.cache("testCache");

        assertEquals(ENTRY_COUNT, migrated.size());

        for (int key = 0; key < ENTRY_COUNT; key++)
            assertEquals(Integer.valueOf(key), migrated.get(key));
    }

    /** Verifies that all source-partition entries were copied after a topology change. */
    private void assertMigratedKeys(List<Integer> keys) {
        IgniteCache<Integer, Integer> migrated = dest.cache("testCache");

        assertEquals(keys.size(), migrated.size());

        for (Integer key : keys)
            assertEquals(key, migrated.get(key));
    }

    /** Stops work and removes the remote event listener. */
    private void cleanup(IgniteInternalFuture<?> migration, IgniteEx evtCluster, UUID listenId, IgniteEx extra) throws Exception {
        if (migration != null && !migration.isDone())
            migration.cancel();

        if (listenId != null)
            evtCluster.events().stopRemoteListen(listenId);

        if (extra != null)
            extra.close();

    }
}
