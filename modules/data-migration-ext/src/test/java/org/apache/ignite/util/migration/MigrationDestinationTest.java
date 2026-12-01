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

import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.configuration.CacheConfiguration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Tests custom {@link MigrationDestination} implementations with thick and thin destinations. */
@RunWith(Parameterized.class)
public class MigrationDestinationTest extends AbstractMigrationTest {
    /** Whether to use a thick source endpoint. */
    @Parameterized.Parameter
    public boolean srcThick;

    /** Whether to use a thick destination endpoint. */
    @Parameterized.Parameter(1)
    public boolean destThick;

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

    /** A custom destination receives the migration categories supported by each endpoint pair. */
    @Test
    public void testCustomMigrationDestination() throws Exception {
        startClusters();

        CustomData val = new CustomData("value", 1, "London");

        src.createCache(new CacheConfiguration<Integer, CustomData>("custom-destination")).put(1, val);

        if (srcThick)
            src.context().distributedMetastorage().write("migration.custom-destination", "metastorage-value");

        TestDestination customDest = new TestDestination(destinationEndpoint(destThick), destThick);

        migrate(srcThick, customDest, new IgniteToIgniteMigrationConfiguration());

        assertTrue(customDest.cnt(MigrationCategory.BINARY_METADATA) > 0);
        assertTrue(customDest.cnt(MigrationCategory.TYPE_MAPPING) > 0);
        assertEquals(1, customDest.cnt(MigrationCategory.CACHE_CONFIGURATION));
        assertEquals(1, customDest.cnt(MigrationCategory.CACHE_ENTRY));
        assertEquals(srcThick, customDest.cnt(MigrationCategory.METASTORAGE_ENTRY) > 0);
        // OTHER is a reserved fallback category and is not emitted by the built-in migration stages.
        assertEquals(0, customDest.cnt(MigrationCategory.OTHER));

        assertEquals(val, dest.cache("custom-destination").get(1));

        if (srcThick && destThick)
            assertEquals("metastorage-value", dest.context().distributedMetastorage().read("migration.custom-destination"));
        else
            assertNull(dest.context().distributedMetastorage().read("migration.custom-destination"));
    }

    /** Wraps a built-in destination and records accepted entities by category. */
    private static class TestDestination implements MigrationDestination<Object> {
        /** Wrapped destination endpoint. */
        private final MigrationDestination<?> delegate;

        /** Whether the wrapped endpoint supports distributed metastorage. */
        private final boolean metastorageSupported;

        /** Accepted migration category counts. */
        private final Map<MigrationCategory, AtomicInteger> accepted = new ConcurrentHashMap<>();

        /** */
        TestDestination(MigrationDestination<?> delegate, boolean metastorageSupported) {
            this.delegate = delegate;
            this.metastorageSupported = metastorageSupported;
        }

        /** Returns the number of accepted entities for a category. */
        int cnt(MigrationCategory category) {
            AtomicInteger val = accepted.get(category);

            return val == null ? 0 : val.get();
        }

        /** Returns the custom destination itself so cache entries flow through {@link #accept}. */
        @Override public Object origin() {
            return this;
        }

        /** {@inheritDoc} */
        @Override public void connect() {
            delegate.connect();
        }

        /** {@inheritDoc} */
        @Override public void close() {
            delegate.close();
        }

        /** {@inheritDoc} */
        @Override public <ENTITY> void accept(MigrationCategory category, ENTITY entity) {
            accepted.computeIfAbsent(category, ignored -> new AtomicInteger()).incrementAndGet();

            if (category == MigrationCategory.METASTORAGE_ENTRY && !metastorageSupported)
                return;

            delegate.accept(category, entity);
        }
    }
}
