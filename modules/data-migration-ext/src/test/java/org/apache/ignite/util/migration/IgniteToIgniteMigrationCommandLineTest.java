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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientMigrationEndpoint;
import org.junit.Test;
import org.springframework.context.support.GenericApplicationContext;

import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.configuration;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.context;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.parse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Command-line option validation, configuration loading and end-to-end migrations. */
public class IgniteToIgniteMigrationCommandLineTest extends AbstractMigrationTest {
    /** Destination provided by the custom CLI endpoint test. */
    private static MigrationDestination<?> commandLineDestination;

    /** Invalid combinations and values are rejected before accessing the configuration paths. */
    @Test
    public void testInvalidOptions() {
        assertThrows(IllegalArgumentException.class, () -> parse());
        assertThrows(IllegalArgumentException.class, () -> parse("--src-client-node-config", "src.xml"));

        invalid("batch-size must be positive", "--batch-size", "0");
        invalid("read-threads must be positive", "--read-threads", "0");
        invalid("read-threads must be positive", "--read-threads", "-1");
        invalid("write-threads must be positive", "--write-threads", "0");
        invalid("write-threads must be positive", "--write-threads", "-1");
        invalid("non-negative", "--read-limit-in-sec", "-1");
        invalid("non-negative", "--write-limit-in-sec", "-1");
        invalid("queue-capacity must be positive", "--queue-capacity", "0");
        invalid("Duplicate option", "--batch-size", "1", "--batch-size", "2");
        invalid("Missing value", "--batch-size");
        invalid("Cache group names must not be empty", "--cache-group-names", "accounts,,reference");
        invalid("Unknown or unsupported option", "--skip-conflict-version");
        invalid("Expected true or false", "--move-data-structures", "yes");
        invalid("Transformer parameters require", "--cache-config-transformer-parameters", "backups=0");
        invalid("Unknown or unsupported option", "--unknown");
        invalid("Unknown or unsupported option", "--no-binary-metadata-create");
        assertTrue(configuration(parse("--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml",
            "--no-binary-metdata-create")).noBinaryMetadataCreate());
        invalid("require '--use-data-streamer'", "--allow-overwrite");
        invalid("Invalid DataStreamer setting", "--use-data-streamer", "--per-node-buffer-size", "0");
        invalid("Invalid DataStreamer setting", "--use-data-streamer", "--per-node-parallel-operations", "0");
        invalid("Invalid DataStreamer setting", "--use-data-streamer", "--per-thread-buffer-size", "0");
        invalid("Invalid DataStreamer setting", "--use-data-streamer", "--timeout", "-2");
        invalid("Invalid DataStreamer setting", "--use-data-streamer", "--auto-flush-frequency", "-1");
        assertThrows(IllegalArgumentException.class, () -> parse(
            "--src-client-node-config", "src.xml", "--src-thin", "127.0.0.1:10800",
            "--dest-thin", "127.0.0.1:10801"));
        assertThrows(IllegalArgumentException.class, () -> parse(
            "--src-thin", "127.0.0.1:10800", "--dest-client-node-config", "dest.xml",
            "--dest-thin", "127.0.0.1:10801"));
        assertThrows(IllegalArgumentException.class, () -> parse(
            "--src-thin", "127.0.0.1:10800", "--dest-thin", "127.0.0.1:10801", "--use-data-streamer"));
    }

    /** DataStreamer requires a thick-client destination, including when the thin configuration is loaded from XML. */
    @Test
    public void testDataStreamerRequiresThickDestination() {
        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> parse(
            "--src-thin", "127.0.0.1:10800", "--dest-thin-config", "destination.xml", "--use-data-streamer"));

        assertEquals("DataStreamer requires '--dest-client-node-config'.", err.getMessage());
    }

    /** Help succeeds without any connection parameters. */
    @Test
    public void testHelp() {
        assertEquals(0, IgniteToIgniteMigrationCommandLine.run("--help"));
    }

    /** Cache definitions expose cache-specific filter and configuration transformer settings. */
    @Test
    public void testCacheConfigurationSettings() {
        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        assertNotNull(cfg.getCacheMigration().cacheConfigurationTransformer());
    }

    /** Valid options are parsed and applied to the configuration. */
    @Test
    public void testValidOptions() {
        Map<String, String> options = parse("--src-client-node-config", "src.xml",
            "--dest-client-node-config", "dest.xml");

        IgniteToIgniteMigrationConfiguration cfg = IgniteToIgniteMigrationCommandLine.configuration(options);

        assertEquals(1, cfg.getCacheData().batchSize());
        assertEquals(1, cfg.getCacheData().readThreads());
        assertEquals(1, cfg.getCacheData().writeThreads());
        assertFalse(cfg.getCacheMigration().noCacheCreate());
        assertEquals(CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY, cfg.getCacheData().queueCapacity());

        IgniteToIgniteMigrationConfiguration skipMetadata = IgniteToIgniteMigrationCommandLine.configuration(parse(
            "--src-thin", "127.0.0.1:10800", "--dest-thin", "127.0.0.1:10801",
            "--skip-expire-time", "--skip-cdc-info"));

        assertTrue(skipMetadata.getCacheData().skipExpireTime());
        assertTrue(skipMetadata.getCacheData().skipConflictVersion());

        IgniteToIgniteMigrationConfiguration noCreate = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--no-cache-create"));

        assertTrue(noCreate.getCacheMigration().noCacheCreate());

        Map<String, String> thinOptions = parse("--src-thin", "127.0.0.1:10800,127.0.0.1:10801",
            "--dest-thin-config", "dest-thin.xml");

        assertTrue(thinOptions.containsKey("src-thin"));
        assertEquals("dest-thin.xml", thinOptions.get("dest-thin-config"));

        IgniteToIgniteMigrationConfiguration explicit = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--read-threads", "3"));

        assertEquals(3, explicit.getCacheData().readThreads());
    }

    /** Configuration XML is loaded and all properties are applied correctly. */
    @Test
    public void testXmlConfiguration() throws Exception {
        try (GenericApplicationContext ctx = context("migration/migration-cfg.xml")) {
            Map<String, IgniteToIgniteMigrationConfiguration> beans =
                ctx.getBeansOfType(IgniteToIgniteMigrationConfiguration.class);

            assertEquals(1, beans.size());
            IgniteToIgniteMigrationConfiguration cfg = beans.values().iterator().next();

            cfg.validate();

            // Shared settings
            assertTrue(cfg.noBinaryMetadataCreate());
            assertTrue(cfg.noMappingsCreate());

            // Cache selection
            assertFalse(cfg.getCacheMigration().moveDataStructures());
            assertEquals(Arrays.asList("grp1", "grp2"),
                new java.util.ArrayList<>(cfg.getCacheMigration().cacheGroupNames()));

            // Cache creation policy
            assertTrue(cfg.getCacheMigration().createCacheIfNotExists());
            assertTrue(cfg.getCacheMigration().noCacheCreate());

            // Data transfer
            assertEquals(256, cfg.getCacheData().batchSize());
            assertEquals(4, cfg.getCacheData().readThreads());
            assertEquals(8, cfg.getCacheData().writeThreads());
            assertEquals(128, cfg.getCacheData().queueCapacity());
            assertEquals(1000, cfg.getCacheData().readLimitInSec());
            assertEquals(2000, cfg.getCacheData().writeLimitInSec());
            assertTrue(cfg.getCacheData().skipExpireTime());
            assertTrue(cfg.getCacheData().skipConflictVersion());
            assertTrue(cfg.getCacheMigration().noCacheCreate());
            assertFalse(cfg.getCacheData().useDataStreamer());

            // Metastorage
            assertEquals(1, cfg.getMetastorage().filters().size());
        }
    }

    /** CLI flags override XML values when explicitly specified. */
    @Test
    public void testXmlConfigurationWithCliOverride() throws Exception {
        Map<String, String> options = parse("--src-client-node-config", "src.xml",
            "--dest-client-node-config", "dest.xml", "--config", "migration/migration-cfg.xml",
            "--batch-size", "512", "--read-threads", "2");

        IgniteToIgniteMigrationConfiguration cfg = configuration(options);

        try (GenericApplicationContext ctx = context("migration/migration-cfg.xml")) {
            Map<String, IgniteToIgniteMigrationConfiguration> beans =
                ctx.getBeansOfType(IgniteToIgniteMigrationConfiguration.class);

            IgniteToIgniteMigrationConfiguration xmlCfg = beans.values().iterator().next();

            Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> transformer = Function.identity();
            xmlCfg.getCacheMigration().setCacheConfigurationTransformer(transformer);

            IgniteToIgniteMigrationCommandLine.merge(cfg, xmlCfg, options);

            assertTrue(cfg.getCacheData().skipConflictVersion());
            assertEquals(2, cfg.getCacheData().readThreads());
            assertEquals(8, cfg.getCacheData().writeThreads());
            assertEquals(128, cfg.getCacheData().queueCapacity());
            assertEquals(1, cfg.getMetastorage().filters().size());
            assertSame(transformer, cfg.getCacheMigration().cacheConfigurationTransformer());
        }

        // CLI-specified value takes precedence
        assertEquals(512, cfg.getCacheData().batchSize());

        Map<String, String> noCreateOptions = parse("--src-thin", "localhost:10800",
            "--dest-thin", "localhost:10801", "--no-cache-create");
        IgniteToIgniteMigrationConfiguration noCreateCfg = configuration(noCreateOptions);
        IgniteToIgniteMigrationConfiguration xmlCfg = new IgniteToIgniteMigrationConfiguration();

        IgniteToIgniteMigrationCommandLine.merge(noCreateCfg, xmlCfg, noCreateOptions);

        assertTrue(noCreateCfg.getCacheMigration().noCacheCreate());
    }

    /** Thick-client migration can use DataStreamer and a destination-aware cache transformer from the CLI. */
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

    /** The command line supports Function cache transformers. */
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

    /** The command line supports thin-client source and destination connections. */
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

    /** A custom destination can be combined with Spring XML migration settings. */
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

    /** A destination-aware transformer is supported with a thin destination. */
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

    /** Configurable Function transformer used by the CLI test. */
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

    /** */
    private static void invalid(String msg, String... args) {
        List<String> all = new ArrayList<>(Arrays.asList("--src-client-node-config", "src.xml",
            "--dest-client-node-config", "dest.xml"));

        all.addAll(Arrays.asList(args));

        IllegalArgumentException err = assertThrows(IllegalArgumentException.class,
            () -> parse(all.toArray(new String[0])));

        assertTrue(err.getMessage(), err.getMessage().contains(msg));
    }
}
