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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cache.query.IgniteQueryErrorCode;
import org.apache.ignite.internal.processors.query.IgniteSQLException;
import org.apache.ignite.internal.processors.query.schema.management.SchemaManager;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.spi.systemview.view.SystemView;
import org.apache.ignite.spi.systemview.view.sql.SqlViewView;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;

/** Transfers SQL views after destination cache configurations have been created. */
public class SqlViewsTransferrer extends AbstractCategoryTransferrer<IgniteEx, T2<String, Serializable>> {
    /** Distributed metastorage key prefix for SQL views. */
    private static final String VIEW_PREFIX = "ignite.internal.sql.view.";

    /** Metastorage selection settings. */
    private final MetastorageMigrationConfiguration mCfg;

    /**
     * @param src Source node.
     * @param log Logger.
     * @param mCfg Metastorage settings.
     */
    public SqlViewsTransferrer(IgniteEx src, IgniteLogger log, MetastorageMigrationConfiguration mCfg) {
        super(src, IgniteMigrationCategory.METASTORAGE_ENTRY, Map.Entry.class, log);

        this.mCfg = mCfg;
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        Map<String, Serializable> records = new TreeMap<>();

        try {
            origin.context().distributedMetastorage().iterate(VIEW_PREFIX, (key, val) -> {
                if (mCfg.filters().stream().noneMatch(filter -> filter.test(key)))
                    records.put(key, val);
            });
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to read SQL view definitions.", e);
        }

        if (!(dest.origin() instanceof IgniteEx dst)) {
            records.forEach((key, val) -> transferEntity(dest, new T2<>(key, val)));

            return;
        }

        SystemView<SqlViewView> sysViews = origin.context().systemView().view(SchemaManager.SQL_VIEWS_VIEW);

        if (sysViews == null)
            throw new IgniteException("Source SQL view metadata is unavailable.");

        List<SqlViewView> views = new ArrayList<>();

        Map<String, Serializable> srcRecords = new TreeMap<>(records);

        for (SqlViewView view : sysViews) {
            String key = viewKey(view.schema(), view.name());

            if (records.remove(key) != null)
                views.add(view);
        }

        if (!records.isEmpty())
            throw new IgniteException("Source SQL view definitions are not registered [keys=" + records.keySet() + "].");

        try {
            for (Iterator<SqlViewView> it = views.iterator(); it.hasNext();) {
                SqlViewView view = it.next();

                String key = viewKey(view.schema(), view.name());

                Serializable dstView = dst.context().distributedMetastorage().read(key);

                if (dstView == null)
                    continue;

                if (dstView.equals(srcRecords.get(key))) {
                    info("Skipped identical destination SQL view [schema='" + view.schema() + "', view='" + view.name() + "'].");

                    it.remove();
                }
                else {
                    throw new IgniteException("Destination SQL view already exists [schema='" + view.schema() +
                        "', view='" + view.name() + "'].");
                }
            }

            while (!views.isEmpty()) {
                boolean progress = false;
                Map<SqlViewView, RuntimeException> validationErrs = new HashMap<>();

                for (Iterator<SqlViewView> it = views.iterator(); it.hasNext();) {
                    SqlViewView view = it.next();

                    try (FieldsQueryCursor<List<?>> cursor = dst.context().query().querySqlFields(
                        new SqlFieldsQuery("SELECT * FROM (" + view.sql() + ") LIMIT 0").setSchema(view.schema()), false)) {
                        cursor.getAll();
                    }
                    catch (RuntimeException e) {
                        if (!missingDependency(e))
                            throw new IgniteException("Failed to validate SQL view [schema='" + view.schema() +
                                "', view='" + view.name() + "'].", e);

                        validationErrs.put(view, e);

                        continue;
                    }

                    dst.context().query().sqlViewManager().createView(view.schema(), view.name(), view.sql(), false);

                    info("Transferred SQL view [schema='" + view.schema() + "', view='" + view.name() + "'].");

                    it.remove();
                    progress = true;
                }

                if (!progress) {
                    for (SqlViewView view : views) {
                        log.warning("Skipped SQL view because its query cannot be validated on the destination " +
                            "[schema='" + view.schema() + "', view='" + view.name() + "', error=" +
                            validationErrs.get(view).getMessage() + "].");
                    }

                    break;
                }
            }
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to create destination SQL view.", e);
        }
    }

    /** Checks whether query validation failed because an SQL dependency is missing. */
    private static boolean missingDependency(Throwable err) {
        for (Throwable cause = err; cause != null; cause = cause.getCause()) {
            if (cause instanceof IgniteSQLException) {
                int code = ((IgniteSQLException)cause).statusCode();

                if (code == IgniteQueryErrorCode.TABLE_NOT_FOUND || code == IgniteQueryErrorCode.SCHEMA_NOT_FOUND ||
                    code == IgniteQueryErrorCode.VIEW_NOT_FOUND || code == IgniteQueryErrorCode.COLUMN_NOT_FOUND)
                    return true;
            }
        }

        return false;
    }

    /** Builds the key used by Ignite's SQL view manager. */
    private static String viewKey(String schema, String name) {
        return VIEW_PREFIX + escape(schema) + '.' + escape(name);
    }

    /** Escapes a name for a distributed metastorage key. */
    private static String escape(String name) {
        return name.replace("\\", "\\\\").replace(".", "\\.");
    }
}
