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

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import javax.cache.Cache;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.client.ClientAffinityConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.binary.BinaryObjectEx;
import org.apache.ignite.internal.binary.BinaryTypeImpl;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.apache.ignite.util.migration.category.type.TypeMappingMigrationEntity;
import org.jetbrains.annotations.Nullable;

import static org.apache.ignite.internal.MarshallerPlatformIds.JAVA_ID;

/** Transfers cache data using thin-client. */
public class ThinClientCacheDataTransferrer extends AbstractCacheDataTransferrer<IgniteClient> {
    /** Consecutive partition tasks per cache before rotating to the next cache. */
    private static final int PARTITION_TASK_CHUNK_SIZE = 32;

    /** Whether binary metadata creation is disabled. */
    private final boolean skipBinaryMeta;

    /** Whether type mapping registration is disabled. */
    private final boolean skipTypeMappings;

    /** Binary type IDs already known at the destination. */
    private final Set<Integer> registeredTypeIds = ConcurrentHashMap.newKeySet();

    /** Per-type registration locks. */
    private final Map<Integer, Object> metadataLocks = new ConcurrentHashMap<>();

    /** Completed partition and whole-cache scans. */
    private final AtomicInteger completedTasks = new AtomicInteger();

    /** Lazy scan task scheduler. */
    private ThinScanTaskScheduler scanScheduler;

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param cfg Migration settings.
     * @param preparedCaches Caches to transfer.
     * @param skipBinaryMeta Whether binary metadata creation is disabled.
     * @param skipTypeMappings Whether mapping registration is disabled.
     * @param transferredTypeIds Binary type IDs already registered at the destination by prior channels, or {@code null}.
     */
    public ThinClientCacheDataTransferrer(
        IgniteClient src,
        IgniteLogger log,
        CacheDataMigrationConfiguration cfg,
        List<CacheConfigurationMigrationEntity> preparedCaches,
        boolean skipBinaryMeta,
        boolean skipTypeMappings,
        @Nullable Collection<Integer> transferredTypeIds
    ) {
        super(src, log, cfg, preparedCaches, CacheType.USER);

        this.skipBinaryMeta = skipBinaryMeta;
        this.skipTypeMappings = skipTypeMappings;

        if (transferredTypeIds != null)
            this.registeredTypeIds.addAll(transferredTypeIds);
    }

    /** {@inheritDoc} */
    @Override void beforeTransfer(IgniteMigrationConsumer<?> dest) {
        log.warning("Thin client source scans do not expose entry versions or expiry timestamps; source entry metadata " +
            "cannot be preserved.");

        List<T2<String, Integer>> caches = new ArrayList<>(cacheNameMap.size());

        for (String cache : cacheNameMap.keySet()) {
            ClientAffinityConfiguration aff = origin.cache(cache).getConfiguration().getAffinityConfiguration();

            int parts = aff == null ? -1 : aff.getPartitions();

            if (parts <= 0)
                log.warning("Source partition count is unavailable; scanning the entire cache [cache='" + cache + "'].");

            caches.add(new T2<>(cache, parts));
        }

        scanScheduler = new ThinScanTaskScheduler(caches);

        info("Prepared thin-client scan tasks [tasks=" + scanScheduler.taskCount() + ", configuredReaders=" +
            mCfg.readThreads() + "].");
    }

    /** {@inheritDoc} */
    @Override void submitReadTasks(ExecutorService exec, int readThreads, IgniteMigrationConsumer<?> dest) {
        for (int i = 0; i < readThreads; i++)
            submitWorker(exec, () -> read(dest));
    }

    /** Reads assigned caches into the bounded writer queue. */
    private Void read(IgniteMigrationConsumer<?> dest) throws InterruptedException {
        try {
            T2<String, Integer> task;
            CacheMigrationBatch batch = null;
            String batchCache = null;
            Set<Object> visited = Collections.newSetFromMap(new IdentityHashMap<>());

            while ((task = scanScheduler.poll()) != null) {
                if (Thread.currentThread().isInterrupted())
                    throw new InterruptedException();

                String cache = task.get1();

                if (!cache.equals(batchCache)) {
                    if (batch != null && !batch.isEmpty())
                        batches.put(batch);

                    batch = new CacheMigrationBatch(cacheNameMap.get(cache), mCfg.batchSize());

                    batchCache = cache;
                }

                batch = readCache(cache, task.get2(), dest, batch, visited);
            }

            if (batch != null && !batch.isEmpty())
                batches.put(batch);

            return null;
        }
        finally {
            readers.decrementAndGet();
        }
    }

    /** {@inheritDoc} */
    @Override boolean sourceProvidesEntryMetadata() {
        return false;
    }

    /** Scans one source partition, or the entire cache when its partition count is unavailable. */
    private CacheMigrationBatch readCache(
        String srcCache,
        int part,
        IgniteMigrationConsumer<?> dest,
        CacheMigrationBatch batch,
        Set<Object> visited
    ) throws InterruptedException {
        ScanQuery<Object, Object> qry = new ScanQuery<>();

        if (part >= 0)
            qry.setPartition(part);

        QueryCursor<?> cursor = origin.cache(srcCache).withKeepBinary().query(qry);

        cursors.add(cursor);

        try (QueryCursor<?> ignored = cursor) {
            for (Object rawEntry : cursor) {
                if (Thread.currentThread().isInterrupted())
                    throw new InterruptedException();

                @SuppressWarnings("unchecked")
                Cache.Entry<Object, Object> cacheEntry = (Cache.Entry<Object, Object>)rawEntry;

                acquireReadPermit();

                CacheMigrationEntry item = new CacheMigrationEntry(cacheEntry.getKey(), cacheEntry.getValue(), null, null);

                read.incrementAndGet();

                visited.clear();

                registerBinaryValue(dest, item.key(), visited);
                registerBinaryValue(dest, item.value(), visited);

                batch = addBatchEntry(batch, item);
            }
        }
        catch (IgniteException e) {
            throw new IgniteException("Failed to scan source cache [cache='" + srcCache + "', partition=" + part + "].", e);
        }
        finally {
            cursors.remove(cursor);
        }

        if (completedTasks.incrementAndGet() == scanScheduler.taskCount())
            info("Finished source caches scans [tasks=" + scanScheduler.taskCount() + ", entries=" + read.get() + "].");

        return batch;
    }

    /** Registers metadata recursively for a binary object and any nested objects in its fields. */
    private void registerBinaryValue(IgniteMigrationConsumer<?> dest, Object val, Set<Object> visited) {
        if (val == null || !visited.add(val))
            return;

        if (val instanceof BinaryObject binary) {
            BinaryType type = binary instanceof BinaryObjectEx ? ((BinaryObjectEx)binary).rawType() : binary.type();

            if (type == null)
                return;

            if (type instanceof BinaryTypeImpl impl)
                registerBinaryType(dest, impl);

            for (String field : type.fieldNames())
                registerBinaryValue(dest, binary.field(field), visited);
        }
        else if (val instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                registerBinaryValue(dest, entry.getKey(), visited);
                registerBinaryValue(dest, entry.getValue(), visited);
            }
        }
        else if (val instanceof Iterable<?> iterable) {
            for (Object item : iterable)
                registerBinaryValue(dest, item, visited);
        }
        else if (val.getClass().isArray() && !val.getClass().getComponentType().isPrimitive()) {
            for (int i = 0; i < Array.getLength(val); i++)
                registerBinaryValue(dest, Array.get(val, i), visited);
        }
    }

    /** Registers one type's binary schema and any Java class mapping available to the migration process. */
    private void registerBinaryType(IgniteMigrationConsumer<?> dest, BinaryTypeImpl type) {
        int typeId = type.metadata().typeId();

        Object mux = metadataLocks.computeIfAbsent(typeId, id -> new Object());

        synchronized (mux) {
            if (registeredTypeIds.contains(typeId))
                return;

            if (!skipBinaryMeta) {
                dest.accept(IgniteMigrationCategory.BINARY_METADATA, type.metadata());

                info("Transferred binary metadata [name='" + type.metadata().typeName() + "', typeId=" + typeId +
                    ", destination=" + dest.origin().getClass().getSimpleName() + "].");
            }

            TypeMappingMigrationEntity mapping = skipTypeMappings ? null : sourceTypeMapping(typeId, type.typeName());

            if (mapping != null)
                registerTypeMapping(dest, mapping);

            registeredTypeIds.add(typeId);
        }
    }

    /** Finds a Java class mapping available to the migration process. */
    private static TypeMappingMigrationEntity sourceTypeMapping(int typeId, String typeName) {
        try {
            Class.forName(typeName, false, Thread.currentThread().getContextClassLoader());

            return new TypeMappingMigrationEntity(JAVA_ID, typeId, typeName);
        }
        catch (ClassNotFoundException ignored) {
            // BinaryObject data can still be copied without a Java class mapping.
        }

        return null;
    }

    /** Registers a source mapping through the destination receiver contract. */
    private void registerTypeMapping(IgniteMigrationConsumer<?> dest, TypeMappingMigrationEntity mapping) {
        if (dest.origin() instanceof IgniteClient && mapping.platformId() != JAVA_ID) {
            log.warning("Thin client cannot register a non-Java platform mapping, leaving it unmapped " +
                "[platformId=" + mapping.platformId() + ", typeName='" + mapping.typeName() + "'].");

            return;
        }

        dest.accept(IgniteMigrationCategory.TYPE_MAPPING, mapping);

        info("Transferred type mapping [name='" + mapping.typeName() + "', typeId=" + mapping.typeId() +
            ", platformId=" + mapping.platformId() + ", destination=" +
            dest.origin().getClass().getSimpleName() + "].");
    }

    /** Produces bounded partition tasks while rotating between caches in chunks. */
    private static final class ThinScanTaskScheduler {
        /** Caches scanned as a whole. */
        private final List<T2<String, Integer>> wholeCaches = new ArrayList<>();

        /** Caches with a known partition count. */
        private final List<T2<String, Integer>> partitionedCaches = new ArrayList<>();

        /** Total number of tasks. */
        private final int taskCnt;

        /** Maximum partition count among caches. */
        private final int maxPartitions;

        /** Next whole-cache task. */
        private int wholeCacheIdx;

        /** First partition in the current partition chunk. */
        private int chunkStart;

        /** Next cache in the current partition chunk. */
        private int cacheIdx;

        /** Cache currently emitting a partition chunk. */
        private T2<String, Integer> currentCache;

        /** Next partition in the current cache chunk. */
        private int nextPart;

        /** Exclusive partition end for the current cache chunk. */
        private int endPart;

        /** @param caches Selected caches. */
        private ThinScanTaskScheduler(List<T2<String, Integer>> caches) {
            int tasks = 0;
            int maxParts = 0;

            for (T2<String, Integer> cache : caches) {
                if (cache.get2() <= 0) {
                    wholeCaches.add(cache);
                    tasks++;
                }
                else {
                    partitionedCaches.add(cache);
                    tasks += cache.get2();
                    maxParts = Math.max(maxParts, cache.get2());
                }
            }

            taskCnt = tasks;
            maxPartitions = maxParts;
        }

        /** @return Number of scheduled tasks. */
        private int taskCount() {
            return taskCnt;
        }

        /** @return Next scan task, or {@code null} when all tasks have been emitted. */
        private synchronized T2<String, Integer> poll() {
            if (wholeCacheIdx < wholeCaches.size())
                return new T2<>(wholeCaches.get(wholeCacheIdx++).get1(), -1);

            while (chunkStart < maxPartitions) {
                if (currentCache != null && nextPart < endPart)
                    return new T2<>(currentCache.get1(), nextPart++);

                currentCache = null;

                if (cacheIdx >= partitionedCaches.size()) {
                    cacheIdx = 0;

                    chunkStart += PARTITION_TASK_CHUNK_SIZE;

                    continue;
                }

                currentCache = partitionedCaches.get(cacheIdx++);

                nextPart = chunkStart;

                endPart = (int)Math.min((long)chunkStart + PARTITION_TASK_CHUNK_SIZE, currentCache.get2());
            }

            return null;
        }
    }
}
