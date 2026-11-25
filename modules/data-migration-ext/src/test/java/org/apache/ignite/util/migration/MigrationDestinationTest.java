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

    /** A custom destination delegates cache entries to the selected built-in endpoint. */
    @Test
    public void testCustomMigrationDestination() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("custom-destination")).put(1, "value");

        TestDestination customDest = new TestDestination(destinationEndpoint(destThick));

        migrate(srcThick, customDest, new IgniteToIgniteMigrationConfiguration());

        assertEquals(1, customDest.cacheConfigurations.get());
        assertEquals(1, customDest.cacheEntries.get());
        assertEquals("value", dest.cache("custom-destination").get(1));
    }

    /** Wraps a built-in destination and records entries accepted by the custom implementation. */
    private static class TestDestination implements MigrationDestination<Object> {
        /** Wrapped destination endpoint. */
        private final MigrationDestination<?> delegate;

        /** Number of cache entries accepted. */
        private final AtomicInteger cacheEntries = new AtomicInteger();

        /** Number of cache configurations accepted. */
        private final AtomicInteger cacheConfigurations = new AtomicInteger();

        /** */
        TestDestination(MigrationDestination<?> delegate) {
            this.delegate = delegate;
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
            if (category == MigrationCategory.CACHE_ENTRY)
                cacheEntries.incrementAndGet();
            else if (category == MigrationCategory.CACHE_CONFIGURATION)
                cacheConfigurations.incrementAndGet();

            delegate.accept(category, entity);
        }
    }
}
