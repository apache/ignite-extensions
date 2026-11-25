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
import java.util.List;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.cluster.ClusterIdAndTag;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.category.metastorage.MetastorageKeyFilter;
import org.junit.Test;

/** Distributed metastorage migration tests. */
public class MetastorageMigrationTest extends AbstractMigrationTest {
    /** Default distributed configuration persisted in metastorage. */
    private static final String BASELINE_AUTO_ADJUST_ENABLED_KEY = "distrConf-baselineAutoAdjustEnabled";

    /** */
    @Test
    public void testMetastorage() throws Exception {
        startClusters();

        src.cluster().baselineAutoAdjustEnabled(false);

        src.context().distributedMetastorage().write("migration.first", "value");
        src.context().distributedMetastorage().write("migration.second", "other");

        sql(src, "CREATE TABLE DMS_MIGRATION_TEST (ID INT PRIMARY KEY, VAL VARCHAR) WITH \"BACKUPS=0\"");
        sql(src, "INSERT INTO DMS_MIGRATION_TEST VALUES (1, 'value')");
        sql(src, "CREATE VIEW DMS_MIGRATION_VIEW AS SELECT ID, VAL FROM DMS_MIGRATION_TEST");

        ClusterIdAndTag srcIdentity = src.context().distributedMetastorage().read("ignite.internal.cluster.id.tag");

        Boolean srcBaselineAutoAdjustEnabled = src.context().distributedMetastorage()
            .read(BASELINE_AUTO_ADJUST_ENABLED_KEY);

        assertEquals(Boolean.FALSE, srcBaselineAutoAdjustEnabled);

        migrate(true, true, new IgniteToIgniteMigrationConfiguration());

        assertEquals("value", dest.context().distributedMetastorage().read("migration.first"));
        assertEquals("other", dest.context().distributedMetastorage().read("migration.second"));

        assertEquals(srcBaselineAutoAdjustEnabled,
            dest.context().distributedMetastorage().read(BASELINE_AUTO_ADJUST_ENABLED_KEY));

        assertEquals(sql(src, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"),
            sql(dest, "SELECT ID, VAL FROM DMS_MIGRATION_VIEW"));

        assertFalse(src.cluster().id().equals(dest.cluster().id()));

        ClusterIdAndTag destIdentity = dest.context().distributedMetastorage().read("ignite.internal.cluster.id.tag");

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

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.getMetastorage().filter(new MetastorageKeyFilter(
            Collections.singleton("SECRET.Password"),
            Collections.singletonList("config.")));

        migrate(true, true, cfg);

        assertEquals("value", dest.context().distributedMetastorage().read("migration.keep"));
        assertNull(dest.context().distributedMetastorage().read("secret.password"));
        assertNull(dest.context().distributedMetastorage().read("Config.SkipMe"));
    }

    /** Executes SQL against the PUBLIC schema. */
    private static List<List<?>> sql(IgniteEx node, String sql) {
        return node.context().query().querySqlFields(new SqlFieldsQuery(sql).setSchema("PUBLIC"), false).getAll();
    }
}
