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

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.events.CacheEvent;
import org.apache.ignite.events.CacheQueryReadEvent;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInternalFuture;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;

import static org.apache.ignite.events.EventType.EVT_CACHE_OBJECT_PUT;
import static org.apache.ignite.events.EventType.EVT_CACHE_QUERY_OBJECT_READ;

/** Migration behavior when a source or destination cluster topology changes mid-transfer. */
public class TopologyChangeMigrationTest extends AbstractMigrationTest {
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
        checkNodeJoin(SRC);
    }

    /** A destination node can join while cache entries are being written. */
    @Test
    public void testDestinationNodeJoinsDuringMigration() throws Exception {
        checkNodeJoin(DEST);
    }

    /** Joins a server once the first source scan starts. */
    private void checkNodeJoin(String clusterName) throws Exception {
        startClusters();

        src.createCache(cacheConfiguration());

        List<Integer> keys = IntStream.range(0, ENTRY_COUNT).boxed().toList();

        try (IgniteDataStreamer<Integer, Integer> streamer = src.dataStreamer("testCache")) {
            keys.forEach(key -> streamer.addData(key, key));
        }

        CountDownLatch firstRead = new CountDownLatch(1);

        UUID listenId = listenForReads(src, null, firstRead);

        IgniteEx extra = null;

        IgniteInternalFuture<?> migration = startMigration(30);

        try {
            assertTrue("Source scan did not start", firstRead.await(20, TimeUnit.SECONDS));

            extra = startExtraServer(clusterName);

            assertFalse("Migration finished before the node joined: " + clusterName, migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedKeys(keys);
        }
        finally {
            cleanup(migration, listenId, extra);
        }
    }

    /** Source partition scans continue on surviving nodes after their primary leaves. */
    @Test
    public void testSourceNodeLeavesDuringMigration() throws Exception {
        startClusters();

        IgniteEx extra = startExtraServer(SRC);

        List<Integer> keys = populatePartition(extra, 2048);

        CountDownLatch readFromExtra = new CountDownLatch(1);

        UUID listenId = listenForReads(src, extra.localNode().id(), readFromExtra);

        IgniteInternalFuture<?> migration = startMigration(100);

        try {
            assertTrue("Partition scan did not reach the source node", readFromExtra.await(30, TimeUnit.SECONDS));

            extra.close();

            assertTrue("Source node did not leave", awaitServerCount(src, 2));
            assertFalse("Migration finished before the source node left", migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedKeys(keys);
        }
        finally {
            cleanup(migration, listenId, extra);
        }
    }

    /** Destination writes continue on surviving nodes after their primary leaves. */
    @Test
    public void testDestinationNodeLeavesDuringMigration() throws Exception {
        startClusters();

        IgniteEx extra = startExtraServer(DEST);

        dest.createCache(cacheConfiguration());

        List<Integer> keys = populatePartition(extra, ENTRY_COUNT);

        CountDownLatch putOnExtra = new CountDownLatch(1);

        extra.events().localListen((CacheEvent evt) -> {
            if ("testCache".equals(evt.cacheName()))
                putOnExtra.countDown();

            return true;
        }, EVT_CACHE_OBJECT_PUT);

        IgniteInternalFuture<?> migration = startMigration(30);

        try {
            assertTrue("No destination write reached the departing node", putOnExtra.await(20, TimeUnit.SECONDS));

            extra.close();

            assertTrue("Destination node did not leave", awaitServerCount(dest, 2));
            assertFalse("Migration finished before the destination node left", migration.isDone());

            migration.get(getTestTimeout(), TimeUnit.MILLISECONDS);

            assertMigratedKeys(keys);
        }
        finally {
            cleanup(migration, null, extra);
        }
    }

    /** Populates a partition owned by the departing server in its cluster. */
    private List<Integer> populatePartition(IgniteEx extra, int cnt) {
        IgniteCache<Integer, Integer> cache = src.createCache(cacheConfiguration());

        int[] parts = extra.affinity(cache.getName()).primaryPartitions(extra.localNode());

        assertTrue("No primary partitions assigned to " + extra.name(), parts.length > 0);

        List<Integer> keys = partitionKeys(cache, parts[0], cnt, 0);

        keys.forEach(key -> cache.put(key, key));

        return keys;
    }

    /** @return Test cache configuration. */
    private static CacheConfiguration<Integer, Integer> cacheConfiguration() {
        return new CacheConfiguration<Integer, Integer>("testCache")
            .setAffinity(new RendezvousAffinityFunction(false, 32))
            .setBackups(1);
    }

    /** Starts a throttled migration in a worker thread. */
    private IgniteInternalFuture<?> startMigration(int limit) {
        IgniteMigrationConfiguration cfg = new IgniteMigrationConfiguration();

        cfg.getCacheData().setReadLimitInSec(limit);
        cfg.getCacheData().setWriteLimitInSec(limit);
        cfg.getCacheData().setSkipConflictVersion(true);
        cfg.getCacheData().setSkipExpireTime(true);
        cfg.getCache().setCreateCacheIfNotExists(true);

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

    /** Verifies that all source-partition entries were copied after a topology change. */
    private void assertMigratedKeys(List<Integer> keys) {
        IgniteCache<Integer, Integer> migrated = dest.cache("testCache");

        assertEquals(keys.size(), migrated.size());

        for (Integer key : keys)
            assertEquals(key, migrated.get(key));
    }

    /** Stops work and removes the remote event listener. */
    private void cleanup(IgniteInternalFuture<?> migration, UUID listenId, IgniteEx extra) throws Exception {
        if (!migration.isDone())
            migration.cancel();

        if (listenId != null)
            src.events().stopRemoteListen(listenId);

        if (extra != null)
            extra.close();
    }
}
