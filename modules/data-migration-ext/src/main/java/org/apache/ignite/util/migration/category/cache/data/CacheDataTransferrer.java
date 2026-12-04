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

package org.apache.ignite.util.migration.category.cache.data;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.affinity.Affinity;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.QueryCursorImpl;
import org.apache.ignite.internal.processors.cache.query.CacheQuery;
import org.apache.ignite.internal.util.lang.GridCloseableIterator;
import org.apache.ignite.internal.util.lang.IgniteOutClosureX;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;

import static org.apache.ignite.internal.processors.cache.query.GridCacheQueryType.SCAN;

/** */
public class CacheDataTransferrer extends AbstractCacheDataTransferrer<IgniteEx> {
    /** Maximum incomplete cache batches a reader may keep before queuing the oldest batch for writing. */
    private static final int MAX_PENDING_CACHE_BATCHES_PER_READER = 8;

    /** Number of partition tasks generated at a time. */
    private static final int PARTITION_TASK_CHUNK_SIZE = 256;

    /** Lazily generated partition tasks. */
    private PartitionTaskScheduler partitionTasks;

    /** Completed partition scans. */
    private final AtomicInteger completed = new AtomicInteger();

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param cfg Migration configuration.
     * @param preparedCaches Selected cache configurations.
     */
    public CacheDataTransferrer(
        IgniteEx src,
        IgniteLogger log,
        CacheDataMigrationConfiguration cfg,
        List<CacheConfigurationMigrationEntity> preparedCaches
    ) {
        this(src, log, cfg, preparedCaches, CacheType.USER);
    }

    /** Creates a cache reader/writer for a selected cache type. */
    protected CacheDataTransferrer(
        IgniteEx src,
        IgniteLogger log,
        CacheDataMigrationConfiguration cfg,
        List<CacheConfigurationMigrationEntity> preparedCaches,
        CacheType cacheType
    ) {
        super(src, log, cfg, preparedCaches, cacheType);
    }

    /** {@inheritDoc} */
    @Override boolean sourceProvidesEntryMetadata() {
        return true;
    }

    /** {@inheritDoc} */
    @Override void beforeTransfer(IgniteMigrationConsumer<?> dest) {
        partitionTasks = new PartitionTaskScheduler(origin, cacheNameMap.keySet());

        info("Prepared source partition scans [partitions=" + partitionTasks.taskCnt + ", caches=" +
            cacheNameMap.size() + "].");
    }

    /** {@inheritDoc} */
    @Override void submitReadTasks(ExecutorService exec, int readThreads, IgniteMigrationConsumer<?> dest) {
        for (int i = 0; i < readThreads; i++)
            submitWorker(exec, this::read);
    }

    /** Reads source partitions and queues cache batches for writing. */
    private Void read() throws InterruptedException {
        try {
            T2<String, Integer> task;
            Map<String, CacheMigrationBatch> pendingBatches = new LinkedHashMap<>();

            while ((task = partitionTasks.poll()) != null) {
                if (Thread.currentThread().isInterrupted())
                    throw new InterruptedException();

                String cache = task.get1();

                CacheMigrationBatch batch = pendingBatches.remove(cache);

                if (batch == null)
                    batch = new CacheMigrationBatch(cacheNameMap.get(cache), mCfg.batchSize());

                batch = readPartition(cache, task.get2(), batch);

                if (!batch.isEmpty())
                    pendingBatches.put(cache, batch);

                if (pendingBatches.size() > MAX_PENDING_CACHE_BATCHES_PER_READER) {
                    Map.Entry<String, CacheMigrationBatch> eldest = pendingBatches.entrySet().iterator().next();

                    batches.put(eldest.getValue());

                    pendingBatches.remove(eldest.getKey());
                }
            }

            for (CacheMigrationBatch batch : pendingBatches.values())
                batches.put(batch);

            return null;
        }
        finally {
            readers.decrementAndGet();
        }
    }

    /** */
    private CacheMigrationBatch readPartition(
        String cache,
        int part,
        CacheMigrationBatch batch
    ) throws InterruptedException {
        long start = System.nanoTime();

        long cnt = 0;

        if (log.isDebugEnabled())
            log.debug("Reading source partition [cache='" + cache + "', partition=" + part + "].");

        QueryCursor<CacheMigrationEntry> cursor = readCursor(origin, cache, part, mCfg.skipExpireTime());

        cursors.add(cursor);

        try (cursor) {
            for (CacheMigrationEntry item : cursor) {
                if (Thread.currentThread().isInterrupted())
                    throw new InterruptedException();

                if (item == null)
                    continue;

                acquireReadPermit();

                read.incrementAndGet();
                cnt++;

                batch = addBatchEntry(batch, item);
            }
        }
        finally {
            cursors.remove(cursor);
        }

        int completedCnt = completed.incrementAndGet();

        if (log.isDebugEnabled()) {
            log.debug("Finished source partition [cache='" + cache + "', partition=" + part +
                ", entries=" + cnt + ", elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) +
                ", completed=" + completedCnt + ", total=" + partitionTasks.taskCnt + "].");
        }

        if (completedCnt == partitionTasks.taskCnt)
            info("Finished source partition scans [partitions=" + partitionTasks.taskCnt + ", entries=" + read.get() + "].");

        return batch;
    }

    /**
     * Lazily creates bounded task windows and interleaves each by primary node to spread scans across source servers
     * without materializing tasks for every partition at once.
     */
    private static final class PartitionTaskScheduler {
        /** Source caches and their affinity functions. */
        private final List<T2<String, Affinity<?>>> caches = new ArrayList<>();

        /** Number of source partition tasks. */
        private final int taskCnt;

        /** Pending tasks in the current bounded window. */
        private final Deque<T2<String, Integer>> ready = new ArrayDeque<>();

        /** Node groups in the current window. */
        private final List<Deque<T2<String, Integer>>> byNode = new ArrayList<>();

        /** Cache index of the next source partition. */
        private int cacheIdx;

        /** Partition index of the next source partition. */
        private int partIdx;

        /** Number of tasks already generated. */
        private int generated;

        /** @param src Source cluster. @param cacheNames Selected cache names. */
        private PartitionTaskScheduler(IgniteEx src, Collection<String> cacheNames) {
            int cnt = 0;

            for (String cache : cacheNames) {
                Affinity<?> aff = src.affinity(cache);

                caches.add(new T2<>(cache, aff));

                cnt += aff.partitions();
            }

            taskCnt = cnt;
        }

        /** @return Next task, or {@code null} if exhausted. */
        private synchronized T2<String, Integer> poll() {
            while (ready.isEmpty() && generated < taskCnt)
                fillWindow();

            return ready.pollFirst();
        }

        /** Generates at most one bounded window of source partition tasks. */
        private void fillWindow() {
            Map<UUID, Deque<T2<String, Integer>>> windowByNode = new LinkedHashMap<>();

            int windowSize = 0;

            while (windowSize < PARTITION_TASK_CHUNK_SIZE && generated < taskCnt) {
                T2<String, Affinity<?>> cache = caches.get(cacheIdx);

                Affinity<?> aff = cache.get2();

                int part = partIdx++;

                if (partIdx == aff.partitions()) {
                    cacheIdx++;

                    partIdx = 0;
                }

                UUID primary = aff.mapPartitionToNode(part).id();

                windowByNode.computeIfAbsent(primary, id -> new ArrayDeque<>()).add(new T2<>(cache.get1(), part));

                windowSize++;

                generated++;
            }

            byNode.clear();
            byNode.addAll(windowByNode.values());

            boolean added;

            do {
                added = false;

                for (Deque<T2<String, Integer>> parts : byNode) {
                    if (!parts.isEmpty()) {
                        ready.addLast(parts.removeFirst());

                        added = true;
                    }
                }
            }
            while (added);
        }
    }

    /** */
    @SuppressWarnings("unchecked")
    private static QueryCursor<CacheMigrationEntry> readCursor(
        IgniteEx ig,
        String cache,
        int part,
        boolean skipExpireTime
    ) {
        // Ensures the source cache is open and started before scanning it.
        try {
            ig.context().cache().getOrStartCache(cache);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to open source cache [cache='" + cache + "'].", e);
        }

        GridCacheContext<Object, Object> cCtx = ig.cachex(cache).context();

        return new QueryCursorImpl<>(() -> {
            try {
                ClusterNode primaryNode = ig.affinity(cache).mapPartitionToNode(part);

                CacheQuery<CacheMigrationEntry> qry = cCtx.queries().createScanQuery(
                    null,
                    new CacheEntryMigrationReader(cache, skipExpireTime),
                    part,
                    true,
                    false,
                    Collections.emptySet()
                );

                return cCtx.kernalContext().query().executeQuery(
                    SCAN,
                    cache,
                    cCtx,
                    new IgniteOutClosureX<GridCloseableIterator<CacheMigrationEntry>>() {
                        @Override
                        public GridCloseableIterator<CacheMigrationEntry> applyx() throws IgniteCheckedException {
                            return cCtx.queries().scanQueryDistributed(qry, Collections.singleton(primaryNode));
                        }
                    },
                    true
                );
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to scan source partition [cache='" + cache + "'].", e);
            }
        });
    }
}
