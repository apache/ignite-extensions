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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.cache.expiry.Duration;
import javax.cache.expiry.ModifiedExpiryPolicy;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.internal.client.thin.TcpClientCache;
import org.apache.ignite.internal.processors.cache.CacheType;
import org.apache.ignite.internal.processors.cache.GridCacheContext;
import org.apache.ignite.internal.processors.cache.IgniteInternalCache;
import org.apache.ignite.internal.processors.cache.KeyCacheObject;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrExpirationInfo;
import org.apache.ignite.internal.processors.cache.dr.GridCacheDrInfo;
import org.apache.ignite.internal.processors.cache.version.GridCacheVersion;
import org.apache.ignite.internal.thread.IgniteThreadFactory;
import org.apache.ignite.internal.util.BasicRateLimiter;
import org.apache.ignite.internal.util.typedef.T3;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;
import org.apache.ignite.util.migration.category.cache.configuration.CacheConfigurationMigrationEntity;
import org.jetbrains.annotations.Nullable;

/**
 * Shared reader/writer pipeline for cache-data transferrers.
 *
 * @param <SRC> Type of the source connection used to read from the source cluster.
 */
public abstract class AbstractCacheDataTransferrer<SRC> extends AbstractCategoryTransferrer<SRC, CacheMigrationEntry> {
    /** Progress reporter period in seconds. */
    private static final int PROGRESS_PERIOD = 30;

    /** Progress reporter thread name. */
    private static final String REPORTER_THREAD_NAME = "migration-cache-log";

    /** Cache data worker thread name. */
    private static final String WORKER_THREAD_NAME = "cache-data-migration";

    /** Migration configuration. */
    final CacheDataMigrationConfiguration mCfg;

    /** Source cache name to destination cache name. */
    final Map<String, String> cacheNameMap;

    /** Writer batches queue. */
    final BlockingQueue<CacheMigrationBatch> batches;

    /** Active source query cursors. */
    final Set<QueryCursor<?>> cursors = ConcurrentHashMap.newKeySet();

    /** Remaining reader workers. */
    final AtomicInteger readers;

    /** Read entry count. */
    final AtomicLong read = new AtomicLong();

    /** Written entry count. */
    final AtomicLong written = new AtomicLong();

    /** Read rate limiter. */
    final BasicRateLimiter readLimiter;

    /** Write rate limiter. */
    final BasicRateLimiter writeLimiter;

    /** Destination streamers. */
    private @Nullable Map<String, IgniteDataStreamer<Object, Object>> streamers;

    /** Whether streamer cleanup has started. */
    private boolean streamersClosed;

    /** Caches already reported as thin conflict-aware writes. */
    private @Nullable Set<String> thinConflictWarned;

    /** First cache-data worker failure. */
    private volatile Throwable workerFailure;

    /**
     * @param src Connected source.
     * @param log Logger.
     * @param mCfg Data transfer settings.
     * @param preparedCaches Selected cache configurations.
     */
    AbstractCacheDataTransferrer(
        SRC src,
        IgniteLogger log,
        CacheDataMigrationConfiguration mCfg,
        List<CacheConfigurationMigrationEntity> preparedCaches,
        CacheType cacheType
    ) {
        super(src, IgniteMigrationCategory.CACHE_ENTRY, CacheMigrationEntry.class, log);

        this.mCfg = mCfg;
        this.cacheNameMap = new HashMap<>(preparedCaches.size());

        for (CacheConfigurationMigrationEntity cache : preparedCaches) {
            if (cache.type() == cacheType)
                this.cacheNameMap.put(cache.sourceName(), cache.configuration().getName());
        }

        this.batches = new ArrayBlockingQueue<>(mCfg.queueCapacity());
        this.readers = new AtomicInteger();
        this.readLimiter = new BasicRateLimiter(mCfg.readLimitInSec());
        this.writeLimiter = new BasicRateLimiter(mCfg.writeLimitInSec());
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        if (cacheNameMap.isEmpty()) {
            info("No caches selected for cache data transfer.");

            return;
        }

        if (!(dest.origin() instanceof IgniteEx) && !(dest.origin() instanceof IgniteClient)) {
            log.warning("Destination connection type is not recognized for optimized cache writes. Conflict versions, " +
                "expiration metadata and DataStreamer are not available.");
        }

        beforeTransfer(dest);

        // Cap concurrent readers when throttling so low read limits do not open excessive scan cursors.
        int readThreads = mCfg.readLimitInSec() == 0
            ? mCfg.readThreads()
            : Math.min(mCfg.readThreads(), mCfg.readLimitInSec());

        readers.set(readThreads);

        ExecutorService exec = Executors.newFixedThreadPool(
            readThreads + mCfg.writeThreads(),
            new IgniteThreadFactory(null, WORKER_THREAD_NAME)
        );

        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor(
            new IgniteThreadFactory(null, REPORTER_THREAD_NAME));

        boolean success = false;

        try {
            workerFailure = null;

            reporter.scheduleAtFixedRate(
                () -> info("Migration records [read=" + read.get() + ", written=" + written.get() + "]."),
                PROGRESS_PERIOD,
                PROGRESS_PERIOD,
                TimeUnit.SECONDS
            );

            submitReadTasks(exec, readThreads, dest);

            for (int i = 0; i < mCfg.writeThreads(); i++)
                submitWorker(exec, () -> write(dest));

            exec.shutdown();

            while (!exec.awaitTermination(1, TimeUnit.MINUTES)) {
                // Wait until all workers finish.
            }

            if (workerFailure != null)
                throw new IgniteException("Migration worker failed.", workerFailure);

            success = true;

            info("Migration records [read=" + read.get() + ", written=" + written.get() + "].");
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new IgniteException("Migration interrupted.", e);
        }
        finally {
            reporter.shutdownNow();

            cursors.forEach(cursor -> U.close(cursor, log));

            try {
                closeStreamers(success);
            }
            finally {
                if (success)
                    exec.shutdown();
                else
                    exec.shutdownNow();
            }
        }
    }

    /** */
    final void submitWorker(ExecutorService pool, Callable<Void> worker) {
        try {
            pool.execute(() -> {
                try {
                    worker.call();
                }
                catch (Throwable e) {
                    synchronized (this) {
                        if (workerFailure == null)
                            workerFailure = e;
                    }

                    if (e instanceof InterruptedException)
                        Thread.currentThread().interrupt();

                    pool.shutdownNow();
                }
            });
        }
        catch (RejectedExecutionException e) {
            if (workerFailure == null)
                throw e;
        }
    }

    /** Hook run once, after the empty-selection check and before the worker pools are created. */
    void beforeTransfer(IgniteMigrationConsumer<?> dest) {
        // No-op.
    }

    /** @return Whether the source scan provides entry versions and expiry timestamps. */
    abstract boolean sourceProvidesEntryMetadata();

    /** @return Whether source conflict versions should be preserved. */
    protected boolean preserveConflictVersions() {
        return !mCfg.skipConflictVersion();
    }

    /**
     * Submits one read task per reader worker.
     *
     * @param exec Worker completion service.
     * @param readThreads Number of reader threads.
     * @param dest Migration destination.
     */
    abstract void submitReadTasks(
        ExecutorService exec,
        int readThreads,
        IgniteMigrationConsumer<?> dest
    );

    /** Consumes writer batches until every reader has finished. */
    private Void write(IgniteMigrationConsumer<?> dest) throws IgniteInterruptedCheckedException {
        try {
            while (readers.get() != 0 || !batches.isEmpty()) {
                CacheMigrationBatch batch = batches.poll(100, TimeUnit.MILLISECONDS);

                if (batch != null) {
                    writeLimiter.acquire(batch.entries.size());

                    writeBatch(dest, batch);

                    written.addAndGet(batch.entries.size());
                }
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new IgniteInterruptedCheckedException(e);
        }

        return null;
    }

    /** Writes a batch using the best API exposed by the destination connection. */
    void writeBatch(IgniteMigrationConsumer<?> dest, CacheMigrationBatch batch) {
        Object origin = dest.origin();

        if (origin instanceof IgniteEx ig)
            writeBatchWithThickClient(ig, batch);
        else if (origin instanceof IgniteClient client)
            writeBatchWithThinClient(client, batch);
        else
            dest.acceptAll(IgniteMigrationCategory.CACHE_ENTRY, batch.entries);
    }

    /** Acquires a single read permit. */
    final void acquireReadPermit() throws InterruptedException {
        try {
            readLimiter.acquire(1);
        }
        catch (IgniteInterruptedCheckedException e) {
            Thread.currentThread().interrupt();

            throw new InterruptedException();
        }
    }

    /**
     * Adds an entry to the in-progress batch, flushing and resetting it once the batch is full.
     *
     * @param item Entry.
     * @param batch Current batch buffer.
     * @return The buffer to keep appending to.
     */
    final CacheMigrationBatch addBatchEntry(
        CacheMigrationBatch batch,
        CacheMigrationEntry item
    ) throws InterruptedException {
        batch.add(item);

        if (batch.entries.size() == mCfg.batchSize()) {
            batches.put(batch);

            return new CacheMigrationBatch(batch.cacheName, mCfg.batchSize());
        }

        return batch;
    }

    /** Flushes or discards DataStreamer buffers once every writer thread has finished. */
    private void closeStreamers(boolean flush) {
        IgniteException error = null;
        Collection<IgniteDataStreamer<Object, Object>> toClose;

        synchronized (this) {
            streamersClosed = true;

            toClose = streamers == null ? Collections.emptyList() : streamers.values();

            streamers = null;
        }

        for (IgniteDataStreamer<Object, Object> streamer : toClose) {
            try {
                streamer.close(!flush);
            }
            catch (Throwable e) {
                if (flush) {
                    if (error == null)
                        error = new IgniteException("Failed to flush DataStreamer migration buffers.", e);
                    else
                        error.addSuppressed(e);
                }
                else
                    log.warning("Failed to cancel DataStreamer after migration failure.", e);
            }
        }

        if (error != null)
            throw error;
    }

    /** Gets or creates the streamer for a destination cache. */
    protected synchronized IgniteDataStreamer<Object, Object> streamer(IgniteEx ig, String name) {
        if (streamersClosed)
            throw new IgniteException("Migration streamers are already closed.");

        if (streamers == null)
            streamers = new HashMap<>();

        return streamers.computeIfAbsent(name, key -> {
            IgniteDataStreamer<Object, Object> res = ig.dataStreamer(key);

            try {
                res.skipStore(true);

                mCfg.dataStreamerConfiguration().accept(res);

                return res;
            }
            catch (Throwable e) {
                res.close(true);

                throw e;
            }
        });
    }

    /** Writes a batch to a {@link Ignite}. */
    private void writeBatchWithThickClient(IgniteEx dest, CacheMigrationBatch entryBatch) {
        IgniteInternalCache<Object, Object> destCache = dest.cachex(entryBatch.cacheName);

        if (destCache == null) {
            try {
                // Open the existing cluster cache on this client; the null configuration does not create a cache.
                destCache = dest.context().cache().getOrStartCache(entryBatch.cacheName);
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to open destination cache [cache='" + entryBatch.cacheName + "'].", e);
            }
        }

        if (destCache == null)
            throw new IgniteException("Destination cache is not available [cache='" + entryBatch.cacheName + "'].");

        boolean keepVer = preserveConflictVersions() && (sourceProvidesEntryMetadata() || entryBatch.hasVersions);

        if (mCfg.useDataStreamer()) {
            if (preserveConflictVersions() && entryBatch.hasVersions || !mCfg.skipExpireTime() && entryBatch.hasExpireTime) {
                throw new IgniteException("DataStreamer cannot preserve cache entry metadata. " +
                    "Use '--skip-cdc-info' and '--skip-expire-time', or disable DataStreamer.");
            }

            IgniteDataStreamer<Object, Object> streamer = streamer(dest, entryBatch.cacheName);

            for (CacheMigrationEntry entry : entryBatch.entries)
                streamer.addData(entry.key(), destinationValue(destCache.context(), entry));

            return;
        }

        if (keepVer && !destCache.context().conflictNeedResolve()) {
            throw new IgniteException("Conflict resolution must be configured on the destination servers " +
                "and client node to preserve conflict versions [cache='" + entryBatch.cacheName + "']. " +
                "Use '--skip-cdc-info' to ignore source versions.");
        }

        if (keepVer || !mCfg.skipExpireTime() && entryBatch.hasExpireTime) {
            Map<KeyCacheObject, GridCacheDrInfo> batch = new LinkedHashMap<>();

            for (CacheMigrationEntry entry : entryBatch.entries) {
                long expire = mCfg.skipExpireTime() || entry.expireTime() == null ? 0 : entry.expireTime();

                if (expire > 0 && expire <= System.currentTimeMillis())
                    continue;

                GridCacheVersion ver = keepVer
                    ? entry.version()
                    : destCache.context().versions().next(destCache.context().affinity().affinityTopologyVersion().topologyVersion());

                if (ver == null)
                    throw new IgniteException("Missing source conflict version [cache='" + entryBatch.cacheName + "'].");

                ver = ver.conflictVersion();

                KeyCacheObject cacheKey = destCache.context().toCacheKeyObject(entry.key());

                Object val = destinationValue(destCache.context(), entry);

                GridCacheDrInfo info = expire == 0
                    ? new GridCacheDrInfo(destCache.context().toCacheObject(val), ver)
                    : new GridCacheDrExpirationInfo(destCache.context().toCacheObject(val), ver, 0, expire);

                batch.put(cacheKey, info);
            }

            if (!batch.isEmpty()) {
                try {
                    destCache.putAllConflict(batch);
                }
                catch (IgniteCheckedException e) {
                    throw new IgniteException("Failed to write conflict-aware batch [cache='" + entryBatch.cacheName + "'].", e);
                }
            }
        }
        else {
            Map<Object, Object> batch = new LinkedHashMap<>();

            for (CacheMigrationEntry entry : entryBatch.entries)
                batch.put(entry.key(), destinationValue(destCache.context(), entry));

            if (!mCfg.skipExpireTime() && sourceProvidesEntryMetadata())
                destCache = destCache.withExpiryPolicy(new ModifiedExpiryPolicy(Duration.ETERNAL));

            try {
                if (batch.size() == 1) {
                    Map.Entry<Object, Object> entry = batch.entrySet().iterator().next();

                    destCache.put(entry.getKey(), entry.getValue());
                }
                else if (!batch.isEmpty())
                    destCache.putAll(batch);
            }
            catch (IgniteCheckedException e) {
                throw new IgniteException("Failed to write batch [cache='" + entryBatch.cacheName + "'].", e);
            }
        }
    }

    /** Writes a batch to a {@link IgniteClient} with the public client cache APIs. */
    @SuppressWarnings("unchecked")
    private void writeBatchWithThinClient(IgniteClient dest, CacheMigrationBatch entryBatch) {
        List<CacheMigrationEntry> entries = entryBatch.entries;

        ClientCache<Object, Object> cache = dest.cache(entryBatch.cacheName).withKeepBinary();

        long now = System.currentTimeMillis();

        boolean keepVer = preserveConflictVersions() && (sourceProvidesEntryMetadata() || entryBatch.hasVersions);

        if (keepVer) {
            boolean firstConflictWrite;

            synchronized (this) {
                if (thinConflictWarned == null)
                    thinConflictWarned = new HashSet<>();

                firstConflictWrite = thinConflictWarned.add(entryBatch.cacheName);
            }

            if (firstConflictWrite) {
                log.warning("Preserving source conflict versions through a thin destination uses Ignite's " +
                    "internal conflict-aware client operation; the destination cluster must have conflict " +
                    "resolution enabled [cache='" + entryBatch.cacheName + "'].");
            }

            Map<Object, T3<Object, GridCacheVersion, Long>> conflictBatch = new LinkedHashMap<>();

            for (CacheMigrationEntry entry : entries) {
                if (entry.version() == null) {
                    throw new IgniteException("Thin conflict-aware batch contains entries without versions [cache='" +
                        entryBatch.cacheName + "'].");
                }

                long expire = mCfg.skipExpireTime() || entry.expireTime() == null ? 0 : entry.expireTime();

                if (expire > 0 && expire <= now)
                    continue;

                conflictBatch.put(entry.key(), new T3<>(entry.value(), entry.version().conflictVersion(), expire));
            }

            if (!conflictBatch.isEmpty())
                ((TcpClientCache<Object, Object>)cache).putAllConflict(conflictBatch);

            return;
        }

        boolean hasExpiry = !mCfg.skipExpireTime() && entryBatch.hasExpireTime;

        if (!hasExpiry) {
            Map<Object, Object> values = new LinkedHashMap<>();

            for (CacheMigrationEntry entry : entries)
                values.put(entry.key(), entry.value());

            if (!values.isEmpty())
                cache.putAll(values);

            return;
        }

        // Absolute source expiry is converted to a remaining TTL immediately before the operation.
        for (CacheMigrationEntry entry : entries) {
            long expire = entry.expireTime() == null ? 0 : entry.expireTime();

            if (expire > 0 && expire <= now)
                continue;

            Duration ttl = expire == 0 ? Duration.ETERNAL : new Duration(TimeUnit.MILLISECONDS, expire - now);

            cache.withExpirePolicy(new ModifiedExpiryPolicy(ttl)).put(entry.key(), entry.value());
        }
    }

    /** Prepares an entry value for this transferrer's destination cache. */
    protected Object destinationValue(GridCacheContext<?, ?> ctx, CacheMigrationEntry entry) {
        return entry.value();
    }

    /** A batch of entries and their metadata flags, exclusively owned by one reader or writer. */
    static final class CacheMigrationBatch {
        /** Destination cache name. */
        private final String cacheName;

        /** Batch entries. */
        private final List<CacheMigrationEntry> entries;

        /** Whether any entry has a conflict version. */
        private boolean hasVersions;

        /** Whether any entry has an expiration timestamp. */
        private boolean hasExpireTime;

        /** @param cacheName Destination cache. @param capacity Initial entry capacity. */
        CacheMigrationBatch(String cacheName, int capacity) {
            this.cacheName = cacheName;
            this.entries = new ArrayList<>(capacity);
        }

        /** Adds an entry and records its metadata while the reader is already visiting it. */
        void add(CacheMigrationEntry entry) {
            entry.cacheName(cacheName);
            entries.add(entry);
            hasVersions |= entry.version() != null;
            hasExpireTime |= entry.expireTime() != null;
        }

        /** @return Whether the batch has no entries. */
        boolean isEmpty() {
            return entries.isEmpty();
        }
    }
}
