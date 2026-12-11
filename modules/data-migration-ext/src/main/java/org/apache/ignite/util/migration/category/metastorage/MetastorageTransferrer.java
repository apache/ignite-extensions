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

package org.apache.ignite.util.migration.category.metastorage;

import java.io.Serializable;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;

/** Transfers distributed metastorage entries. */
public class MetastorageTransferrer extends AbstractCategoryTransferrer<IgniteEx, T2<String, Serializable>> {
    /** */
    private static final String VIEW_PREFIX = "ignite.internal.sql.view.";

    /** */
    private static final String CLUSTER_ID_TAG_KEY = "ignite.internal.cluster.id.tag";

    /** */
    private static final String GRACEFUL_SHUTDOWN_KEY = "ignite.internal.graceful.shutdown";

    /** */
    private final MetastorageMigrationConfiguration mCfg;

    /** */
    private final boolean hasSqlSchemas;

    /**
     * @param from Migration source.
     * @param hasSqlSchemas Whether the destination has an SQL schema.
     * @param log Logger.
     * @param mCfg Metastorage transfer settings.
     */
    public MetastorageTransferrer(
        IgniteEx from,
        boolean hasSqlSchemas,
        IgniteLogger log,
        MetastorageMigrationConfiguration mCfg
    ) {
        super(from, IgniteMigrationCategory.METASTORAGE_ENTRY, Map.Entry.class, log);

        this.hasSqlSchemas = hasSqlSchemas;
        this.mCfg = mCfg;
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        List<MetastorageKeyFilter> filters = mCfg.filters();

        boolean allKeys = mCfg.includedKeys().contains("*");

        if (!mCfg.includedKeys().isEmpty() || !mCfg.includedPrefixes().isEmpty()) {
            log.warning(allKeys
                ? "All metastorage entries are selected, including cluster identity and internal settings; " +
                    "destination values can be overwritten."
                : "Explicitly selected metastorage entries can overwrite destination values.");
        }

        try {
            origin.context().distributedMetastorage().iterate("", (key, val) -> {
                boolean isView = key.toLowerCase(Locale.ROOT).startsWith(VIEW_PREFIX);

                boolean selected = !isView && (allKeys || mCfg.includedKeys().contains(key) ||
                    mCfg.includedPrefixes().stream().anyMatch(key::startsWith));

                if (!selected || !allKeys && !portable(key, hasSqlSchemas) || filters.stream().anyMatch(filter -> filter.test(key))) {
                    info("Skipped distributed metastorage entry [key='" + key + "', reason='filtered out'].");

                    return;
                }

                transferEntity(dest, new T2<>(key, val));
            });
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to read distributed metastorage entries.", e);
        }
    }

    /** {@inheritDoc} */
    @Override protected String entityDescription(T2<String, Serializable> entry) {
        return "distributed metastorage entry [key='" + entry.getKey() + "']";
    }

    /** @return Whether the key can be copied by the portability filter. */
    private static boolean portable(String key, boolean hasSqlSchemas) {
        String normalized = key.toLowerCase(Locale.ROOT);

        return !CLUSTER_ID_TAG_KEY.equals(normalized) && !GRACEFUL_SHUTDOWN_KEY.equals(normalized) &&
            (hasSqlSchemas || !normalized.startsWith(VIEW_PREFIX));
    }
}
