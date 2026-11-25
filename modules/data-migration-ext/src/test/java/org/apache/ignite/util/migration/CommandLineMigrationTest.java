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

import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientMigrationEndpoint;
import org.junit.Test;

/** End-to-end command-line migration tests. */
public class CommandLineMigrationTest extends AbstractMigrationTest {
    /** Destination provided by the custom CLI endpoint test. */
    private static MigrationDestination<?> commandLineDestination;

    /** */
    @Test
    public void testCommandLine() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--skip-cdc-info", "--skip-expire-time", "--batch-size", "3",
            "--use-data-streamer", "--allow-overwrite", "--per-node-buffer-size", "7",
            "--per-node-parallel-operations", "2", "--per-thread-buffer-size", "2",
            "--timeout", "5000", "--auto-flush-frequency", "100",
            "--cache-config-transformer", RenameTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-cli").get(1));
    }

    /** */
    @Test
    public void testCommandLineFunctionTransformer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("function-cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--skip-cdc-info", "--cache-config-transformer", FunctionRenameTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=function-"));

        assertEquals("value", dest.cache("function-function-cli").get(1));
    }

    /** */
    @Test
    public void testThinClientCommandLine() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("thin-cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-thin", thinAddress(SRC + "-0"),
            "--dest-thin", thinAddress(DEST + "-0"),
            "--batch-size", "3"));

        assertEquals("value", dest.cache("thin-cli").get(1));
    }

    /** A custom destination can be selected by CLI arguments while migration settings come from Spring XML. */
    @Test
    public void testCustomDestinationWithXmlConfiguration() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("custom-destination")
            .setGroupName("grp1")).put(1, "value");
        dest.createCache(new CacheConfiguration<Integer, String>("custom-destination")
            .setGroupName("grp1"));

        commandLineDestination = ThickClientMigrationEndpoint.create(
            getConfiguration(DEST + "-writer").setClientMode(true));

        try {
            assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
                "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
                "--destination", CliDestination.class.getName(),
                "--config", getClass().getResource("/migration/migration-cfg.xml").toExternalForm(),
                "--skip-cdc-info", "--skip-expire-time"));
        }
        finally {
            commandLineDestination = null;
        }

        assertEquals("value", dest.cache("custom-destination").get(1));
    }

    /** */
    @Test
    public void testCommandLineBiFunctionThinDestination() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("thin-bi-function")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-thin", thinAddress(SRC + "-0"), "--dest-thin", thinAddress(DEST + "-0"),
            "--cache-config-transformer", ThinDestinationTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=thin-"));

        assertEquals("value", dest.cache("thin-thin-bi-function").get(1));
    }

    /** Configurable destination-aware transformer used by the CLI test. */
    public static class RenameTransformer
        implements BiFunction<IgniteConfiguration, CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
        /** */
        private String prefix;

        /** */
        public void configure(Map<String, String> parameters) {
            prefix = parameters.get("prefix");
        }

        /** {@inheritDoc} */
        @Override public CacheConfiguration<?, ?> apply(IgniteConfiguration destCfg, CacheConfiguration<?, ?> cfg) {
            return cfg.setName(prefix + cfg.getName());
        }
    }

    /** Configurable source-compatible Function transformer used by the CLI test. */
    public static class FunctionRenameTransformer implements Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
        /** */
        private String prefix;

        /** */
        public void configure(Map<String, String> parameters) {
            prefix = parameters.get("prefix");
        }

        /** {@inheritDoc} */
        @Override public CacheConfiguration<?, ?> apply(CacheConfiguration<?, ?> cfg) {
            return cfg.setName(prefix + cfg.getName());
        }
    }

    /** Destination-aware transformer used with a thin CLI destination. */
    public static class ThinDestinationTransformer
        implements BiFunction<IgniteConfiguration, CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
        /** */
        private String prefix;

        /** */
        public void configure(Map<String, String> parameters) {
            prefix = parameters.get("prefix");
        }

        /** {@inheritDoc} */
        @Override public CacheConfiguration<?, ?> apply(IgniteConfiguration destCfg, CacheConfiguration<?, ?> cfg) {
            return cfg.setName(prefix + cfg.getName());
        }
    }

    /** Custom destination that delegates to the fixture's thick-client endpoint. */
    public static class CliDestination implements MigrationDestination<Object> {
        /** Wrapped destination endpoint. */
        private final MigrationDestination<?> delegate = commandLineDestination;

        /** {@inheritDoc} */
        @Override public Object origin() {
            return delegate.origin();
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
            delegate.accept(category, entity);
        }
    }
}
