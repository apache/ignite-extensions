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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.ignite.Ignite;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheMigrationEntry;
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

    /** Unsupported categories are skipped while cache selection and renaming still apply to cache entries. */
    @Test
    public void testUnsupportedCategories() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("source-cache")).put(1, "value");
        dest.createCache(new CacheConfiguration<Integer, String>("renamed-cache"));

        TestDestination customDest = new TestDestination(destinationEndpoint(destThick), destThick);
        customDest.unsupported = Set.of(MigrationCategory.BINARY_METADATA, MigrationCategory.TYPE_MAPPING,
            MigrationCategory.CACHE_CONFIGURATION, MigrationCategory.METASTORAGE_ENTRY);

        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();
        cfg.getCacheMigration().setCacheConfigurationTransformer(cache -> cache.setName("renamed-cache"));

        migrate(srcThick, customDest, cfg);

        for (MigrationCategory category : customDest.unsupported)
            assertEquals(0, customDest.cnt(category));

        assertEquals(1, customDest.cnt(MigrationCategory.CACHE_ENTRY));
        assertEquals("value", dest.cache("renamed-cache").get(1));
    }

    /** Cache records are not transferred when the destination does not support them. */
    @Test
    public void testUnsupportedCacheEntries() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("unsupported-entries")).put(1, "value");

        TestDestination customDest = new TestDestination(destinationEndpoint(destThick), destThick);
        customDest.unsupported = Set.of(MigrationCategory.CACHE_ENTRY, MigrationCategory.METASTORAGE_ENTRY);

        migrate(srcThick, customDest, new IgniteToIgniteMigrationConfiguration());

        assertEquals(1, customDest.cnt(MigrationCategory.CACHE_CONFIGURATION));
        assertEquals(0, customDest.cnt(MigrationCategory.CACHE_ENTRY));
        assertEquals(0, dest.cache("unsupported-entries").size());
    }

    /** Wraps a built-in destination and records accepted entities by category. */
    private static class TestDestination implements MigrationDestination<Object> {
        /** Wrapped destination endpoint. */
        private final MigrationDestination<?> delegate;

        /** Whether the wrapped endpoint supports distributed metastorage. */
        private final boolean metastorageSupported;

        /** Categories the destination does not accept. */
        private Set<MigrationCategory> unsupported = Set.of();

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
        @Override public boolean supports(MigrationCategory category) {
            return !unsupported.contains(category);
        }

        /** {@inheritDoc} */
        @Override public <ENTITY> void accept(MigrationCategory category, ENTITY entity) {
            assertTrue("Unsupported category was transferred: " + category, supports(category));

            accepted.computeIfAbsent(category, ignored -> new AtomicInteger()).incrementAndGet();

            if (category == MigrationCategory.METASTORAGE_ENTRY && !metastorageSupported)
                return;

            if (category == MigrationCategory.CACHE_ENTRY && delegate.origin() instanceof Ignite ignite) {
                CacheMigrationEntry entry = (CacheMigrationEntry)entity;

                ignite.cache(entry.cacheName()).withKeepBinary().put(entry.key(), entry.value());

                return;
            }

            if (category == MigrationCategory.CACHE_ENTRY && delegate.origin() instanceof IgniteClient client) {
                CacheMigrationEntry entry = (CacheMigrationEntry)entity;

                client.cache(entry.cacheName()).withKeepBinary().put(entry.key(), entry.value());

                return;
            }

            delegate.accept(category, entity);
        }
    }
}
