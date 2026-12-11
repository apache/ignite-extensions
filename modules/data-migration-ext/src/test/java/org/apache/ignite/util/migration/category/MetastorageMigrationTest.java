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

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cluster.ClusterIdAndTag;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageKeyFilter;
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;
import org.apache.ignite.util.migration.category.metastorage.MetastorageTransferrer;
import org.apache.ignite.util.migration.category.metastorage.SqlViewsTransferrer;
import org.junit.Test;

/** Distributed metastorage migration tests. */
public class MetastorageMigrationTest extends AbstractMigrationTest {
    /** Default distributed configuration persisted in metastorage. */
    private static final String BASELINE_AUTO_ADJUST_ENABLED_KEY = "distrConf-baselineAutoAdjustEnabled";

    /** Cluster identity and tag key. */
    private static final String CLUSTER_ID_TAG_KEY = "ignite.internal.cluster.id.tag";

    /** Graceful shutdown key. */
    private static final String GRACEFUL_SHUTDOWN_KEY = "ignite.internal.graceful.shutdown";

    /** */
    @Test
    public void testMetastorage() throws Exception {
        startClusters();

        src.cluster().baselineAutoAdjustEnabled(false);
        dest.cluster().baselineAutoAdjustEnabled(true);

        src.context().distributedMetastorage().write("migration.first", "value");
        src.context().distributedMetastorage().write("migration.second", "other");

        dest.context().distributedMetastorage().write("migration.first", "retained");

        sql(src, "CREATE TABLE DMS_MIGRATION_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO DMS_MIGRATION_TEST VALUES (1, 'value')");
        sql(src, "CREATE VIEW DMS_MIGRATION_VIEW AS SELECT ID, VAL FROM DMS_MIGRATION_TEST");

        ClusterIdAndTag srcIdentity = src.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        Boolean srcBaselineAutoAdjustEnabled = src.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY);

        assertEquals(Boolean.FALSE, srcBaselineAutoAdjustEnabled);

        Boolean destBaselineAutoAdjustEnabled = dest.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY);

        migrate(true, true, new IgniteToIgniteMigrationConfiguration());

        assertEquals("retained", dest.context().distributedMetastorage().read("migration.first"));
        assertNull(dest.context().distributedMetastorage().read("migration.second"));

        assertEquals(destBaselineAutoAdjustEnabled, dest.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY));

        assertEquals(sql(src, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"), sql(dest, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"));

        assertFalse(src.cluster().id().equals(dest.cluster().id()));

        ClusterIdAndTag destIdentity = dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        assertEquals(dest.cluster().id(), destIdentity.id());
        assertFalse(srcIdentity.id().equals(destIdentity.id()));
    }

    /** */
    @Test
    public void testMetastorageKeyFilters() throws Exception {
        startClusters();

        src.context().distributedMetastorage().write("migration.keep", "value");
        src.context().distributedMetastorage().write("secret.password", "pwd");
        src.context().distributedMetastorage().write("Config.SkipMe", "v");
        src.context().distributedMetastorage().write("migration.prefix.entry", "prefix-value");
        src.context().distributedMetastorage().write("migration.other", "not-selected");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getMetastorage().setIncludedKeys(List.of("migration.keep", "secret.password", CLUSTER_ID_TAG_KEY));
        cfg.getMetastorage().setIncludedPrefixes(List.of("Config.", "migration.prefix."));

        dest.context().distributedMetastorage().write("migration.keep", "old");

        cfg.getMetastorage().filter(new MetastorageKeyFilter(
            Collections.singleton("SECRET.Password"),
            Collections.singletonList("config.")
        ));

        migrate(true, true, cfg);

        assertEquals("value", dest.context().distributedMetastorage().read("migration.keep"));
        assertEquals("prefix-value", dest.context().distributedMetastorage().read("migration.prefix.entry"));
        assertNull(dest.context().distributedMetastorage().read("migration.other"));
        assertNull(dest.context().distributedMetastorage().read("secret.password"));
        assertNull(dest.context().distributedMetastorage().read("Config.SkipMe"));
        assertEquals(dest.cluster().id(), ((ClusterIdAndTag)dest.context().distributedMetastorage()
            .read(CLUSTER_ID_TAG_KEY)).id());
    }

    /** Wildcard selects portable source keys and views, subject to explicit exclusions. */
    @Test
    public void testMetastorageWildcard() throws Exception {
        startClusters();

        src.context().distributedMetastorage().write("migration.first", "value");
        src.context().distributedMetastorage().write("migration.second", "value");

        sql(src, "CREATE TABLE WILDCARD_TEST (ID INT PRIMARY KEY, VAL INT)");
        sql(src, "CREATE VIEW WILDCARD_VIEW AS SELECT ID FROM WILDCARD_TEST");

        Set<String> srcKeys = new HashSet<>();

        src.context().distributedMetastorage().iterate("", (key, val) -> srcKeys.add(key));

        assertTrue(srcKeys.contains(CLUSTER_ID_TAG_KEY));
        assertTrue(srcKeys.stream().anyMatch(key -> key.startsWith("ignite.internal.sql.view.")));

        MetastorageMigrationConfiguration cfg = new MetastorageMigrationConfiguration();

        cfg.setIncludedKeys(List.of("*"));

        Set<String> transferred = new HashSet<>();

        IgniteMigrationConsumer<Object> consumer = new IgniteMigrationConsumer<>() {
            @Override public <ENTITY> void accept(IgniteMigrationCategory category, ENTITY entity) {
                transferred.add((String)((Map.Entry<?, ?>)entity).getKey());
            }

            @Override public Object origin() {
                return this;
            }

            @Override public void connect() {
                // No-op.
            }

            @Override public void close() {
                // No-op.
            }
        };

        new MetastorageTransferrer(src, log, cfg).transfer(consumer);
        new SqlViewsTransferrer(src, log, cfg).transfer(consumer);

        srcKeys.remove(CLUSTER_ID_TAG_KEY);
        srcKeys.remove(GRACEFUL_SHUTDOWN_KEY);

        assertEquals(srcKeys, transferred);

        cfg.filter(new MetastorageKeyFilter(List.of("migration.first"), List.of("migration.second")));

        transferred.clear();

        new MetastorageTransferrer(src, log, cfg).transfer(consumer);
        new SqlViewsTransferrer(src, log, cfg).transfer(consumer);

        srcKeys.remove("migration.first");
        srcKeys.remove("migration.second");

        assertEquals(srcKeys, transferred);
    }

    /** Wildcard migration preserves the destination identity and permits a subsequent migration. */
    @Test
    public void testWildcardPreservesDestinationIdentity() throws Exception {
        startClusters();

        ClusterIdAndTag identity = dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY);

        src.context().distributedMetastorage().write("migration.wildcard", "value");

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getMetastorage().setIncludedKeys(List.of("*"));

        migrate(true, true, cfg);

        assertEquals(identity, dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY));
        assertEquals(identity.id(), dest.cluster().id());
        assertEquals("value", dest.context().distributedMetastorage().read("migration.wildcard"));

        migrate(true, true, cfg);

        assertEquals(identity, dest.context().distributedMetastorage().read(CLUSTER_ID_TAG_KEY));
        assertEquals(identity.id(), dest.cluster().id());
    }

    /** Executes SQL against the PUBLIC schema. */
    private static List<List<?>> sql(IgniteEx node, String sql) {
        return node.context().query().querySqlFields(new SqlFieldsQuery(sql).setSchema("PUBLIC"), false).getAll();
    }
}
