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

package org.apache.ignite.util.migration.category.type;

import java.util.ArrayList;
import java.util.List;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.binary.BinaryContext;
import org.apache.ignite.internal.binary.BinaryMetadata;
import org.apache.ignite.lang.IgniteRunnable;
import org.apache.ignite.resources.IgniteInstanceResource;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;

/** Provides binary metadata migration by an {@link Ignite} client node. */
public class BinaryMetadataTransferrer extends AbstractCategoryTransferrer<IgniteEx, BinaryMetadata> {
    /**
     * @param from Migration source.
     * @param log Logger.
     */
    public BinaryMetadataTransferrer(IgniteEx from, IgniteLogger log) {
        super(from, IgniteMigrationCategory.BINARY_METADATA, BinaryMetadata.class, log);
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        BinaryContext bCtxFrom = origin.context().cacheObjects().binaryContext();

        List<Integer> typeIds = new ArrayList<>();

        for (BinaryType type : bCtxFrom.metadata()) {
            BinaryMetadata metadata = bCtxFrom.metadata0(type.typeId());

            if (metadata != null) {
                transferEntity(dest, metadata);

                typeIds.add(metadata.typeId());
            }
        }

        // Metadata updates can return before destination servers finish writing the types to disk. Creating a SQL
        // cache may write the same metadata concurrently, so wait for the pending writes before creating caches.
        if (!typeIds.isEmpty() && dest.origin() instanceof IgniteEx ignite) {
            info("Waiting for binary metadata writes on destination servers [types=" + typeIds.size() + "].");

            try {
                ignite.compute(ignite.cluster().forServers()).broadcast(new AwaitMetadataWrites(typeIds));
            }
            catch (IgniteException e) {
                throw new IgniteException("Failed to await destination binary metadata writes. Ensure the migration extension " +
                    "is installed on destination servers or peer class loading is enabled.", e);
            }
        }
    }

    /** {@inheritDoc} */
    @Override protected String entityDescription(BinaryMetadata metadata) {
        return "binary metadata [name='" + metadata.typeName() + "', typeId=" + metadata.typeId() + "]";
    }

    /** Waits for accepted metadata writes on each destination server before cache creation. */
    private static final class AwaitMetadataWrites implements IgniteRunnable {
        /** */
        private static final long serialVersionUID = 0L;

        /** Transferred type IDs. */
        private final List<Integer> typeIds;

        /** Local destination server. */
        @IgniteInstanceResource
        private transient Ignite ignite;

        /** @param typeIds Transferred type IDs. */
        private AwaitMetadataWrites(List<Integer> typeIds) {
            this.typeIds = typeIds;
        }

        /** {@inheritDoc} */
        @Override public void run() {
            IgniteEx node = (IgniteEx)ignite;

            for (int typeId : typeIds) {
                if (node.context().cacheObjects().binaryContext().metadata0(typeId) == null)
                    throw new IgniteException("Transferred binary metadata is missing [typeId=" + typeId + "].");

                node.context().cacheObjects().waitMetadataWriteIfNeeded(typeId);
            }
        }
    }
}
