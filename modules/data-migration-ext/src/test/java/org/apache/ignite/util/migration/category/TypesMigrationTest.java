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

import java.util.Arrays;
import java.util.Collection;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.util.migration.AbstractMigrationTest;
import org.apache.ignite.util.migration.IgniteToIgniteMigrationConfiguration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Binary cache data and metadata migration across all endpoint combinations. */
@RunWith(Parameterized.class)
public class TypesMigrationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

    /** */
    private static final String KNOWN_CACHE = "known-binary-cache";

    /** */
    private static final String OTHER_CACHE = "other-binary-cache";

    /** Known binary value. */
    private static final CustomData KNOWN_DATA = new CustomData("known", 1, "city");

    /** Additional binary value. */
    private static final OtherData OTHER_DATA = new OtherData("other");

    /** Endpoint pairs. */
    @Parameterized.Parameters(name = "sourceThick={0}, destinationThick={1}")
    public static Collection<Object[]> endpoints() {
        return Arrays.asList(new Object[][] {
            {false, false},
            {false, true},
            {true, false},
            {true, true}
        });
    }

    /** Cache data is copied while explicit binary metadata and type mapping creation are disabled. */
    @Test
    public void testWithDisabledTypesMigration() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, CustomData>("skip-metadata"))
            .put(1, new CustomData("payload", 1, "city"));

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        cfg.setNoBinaryMetadataCreate(true);
        cfg.setNoMappingsCreate(true);

        migrate(srcThick, destThick, cfg);

        assertEquals(1, dest.cache("skip-metadata").size());
        assertNull(dest.binary().type(CustomData.class.getName()));
    }

    /** Binary types migrate when one cache is created through Ignite and another through a thin client. */
    @Test
    public void testDifferentlyCreatedCaches() throws Exception {
        startClusters();

        createKnownCache();
        createOtherCache();

        migrate(srcThick, destThick, new IgniteToIgniteMigrationConfiguration());

        assertMigratedCache(KNOWN_CACHE, KNOWN_DATA);
        assertMigratedCache(OTHER_CACHE, OTHER_DATA);

        for (int i = 0; i < CLUSTER_NODES; i++)
            assertNotNull(grid(DEST + "-" + i).binary().type(CustomData.class.getName()));
    }

    /** Creates the first cache and typed value through an Ignite node. */
    private void createKnownCache() {
        src.createCache(new CacheConfiguration<Integer, CustomData>(KNOWN_CACHE)).put(1, KNOWN_DATA);
    }

    /** Creates a cache and binary type through another thin client on the second source node. */
    private void createOtherCache() {
        try (IgniteClient client = Ignition.startClient(
            new ClientConfiguration().setAddresses(thinAddress(SRC + "-1")))) {
            client.createCache(new ClientCacheConfiguration().setName(OTHER_CACHE));

            client.<Integer, OtherData>cache(OTHER_CACHE).put(1, OTHER_DATA);
        }
    }

    /** Verifies a migrated typed value and its type metadata. */
    private <T> void assertMigratedCache(String cacheName, T expectedVal) {
        T val = dest.<Integer, T>cache(cacheName).get(1);

        assertEquals(expectedVal, val);
        assertNotNull(dest.binary().type(expectedVal.getClass().getName()));
    }

    /** Additional custom value. */
    private static class OtherData {
        /** */
        private final String val;

        /** */
        private OtherData(String val) {
            this.val = val;
        }

        /** {@inheritDoc} */
        @Override public boolean equals(Object obj) {
            return this == obj || obj instanceof OtherData && java.util.Objects.equals(val, ((OtherData)obj).val);
        }

        /** {@inheritDoc} */
        @Override public int hashCode() {
            return java.util.Objects.hash(val);
        }
    }
}
