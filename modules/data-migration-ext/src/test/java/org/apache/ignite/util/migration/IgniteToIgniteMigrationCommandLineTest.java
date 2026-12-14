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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgumentParser;
import org.apache.ignite.stream.StreamReceiver;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.junit.Test;
import org.springframework.context.support.GenericApplicationContext;

import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.configuration;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.context;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.parse;
import static org.junit.Assert.assertThrows;

/** */
public class IgniteToIgniteMigrationCommandLineTest extends AbstractMigrationTest {
    /** Connection arguments used by invalid-option tests. */
    private static final List<String> DEFAULT_CONNECTION_ARGS = List.of(
        "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml"
    );

    /** Destination provided by the custom CLI endpoint test. */
    private static IgniteMigrationConsumer<?> commandLineDestination;

    /** */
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
        invalid("argument specified twice", "--batch-size", "1", "--batch-size", "2");
        invalid("Please specify a value", "--batch-size");
        invalid("Can't parse number", "--batch-size", "");
        invalid("Can't parse number", "--batch-size", "not-a-number");
        invalid("Missing value", "--src-thin-config", "");
        invalid("Cache group names must not be empty", "--cache-group-names", "accounts,,reference");
        invalid("Unexpected argument", "--skip-conflict-version");
        invalid("Expected true or false", "--move-data-structures", "yes");
        invalid("Transformer parameters require", "--cache-config-transformer-parameters", "backups=0");
        invalid("Unexpected argument", "--unknown");
        assertTrue(configuration(parse("--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml",
            "--no-binary-metadata-create")).noBinaryMetadataCreate());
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

    /** Help succeeds even with other, invalid connection parameters. */
    @Test
    public void testHelp() {
        assertEquals(0, IgniteToIgniteMigrationCommandLine.run("--help"));
        assertEquals(0, IgniteToIgniteMigrationCommandLine.run("--src-thin", "invalid", "--help", "--unknown"));
    }

    /** Cache definitions expose cache-specific filter and configuration transformer settings. */
    @Test
    public void testCacheConfigurationSettings() {
        IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

        assertNotNull(cfg.getCache().cacheConfigurationTransformer());
    }

    /** Valid options are parsed and applied to the configuration. */
    @Test
    public void testValidOptions() {
        CLIArgumentParser options = parse("--src-client-node-config", "src.xml",
            "--dest-client-node-config", "dest.xml");

        IgniteToIgniteMigrationConfiguration cfg = IgniteToIgniteMigrationCommandLine.configuration(options);

        assertEquals(1, cfg.getCacheData().batchSize());
        assertEquals(1, cfg.getCacheData().readThreads());
        assertEquals(1, cfg.getCacheData().writeThreads());
        assertTrue(cfg.moveDataStructures());
        assertFalse(cfg.getCache().noCacheCreate());
        assertEquals(CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY, cfg.getCacheData().queueCapacity());

        IgniteToIgniteMigrationConfiguration skipMetadata = IgniteToIgniteMigrationCommandLine.configuration(parse(
            "--src-thin", "127.0.0.1:10800", "--dest-thin", "127.0.0.1:10801",
            "--skip-expire-time", "--skip-cdc-info"));

        assertTrue(skipMetadata.getCacheData().skipExpireTime());
        assertTrue(skipMetadata.getCacheData().skipConflictVersion());

        IgniteToIgniteMigrationConfiguration overwriteStructures = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--overwrite-data-structures"));

        assertTrue(overwriteStructures.overwriteDataStructures());

        IgniteToIgniteMigrationConfiguration noCreate = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--no-cache-create"));

        assertTrue(noCreate.getCache().noCacheCreate());

        IgniteToIgniteMigrationConfiguration skipEnrichment = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--skip-cache-config-enrichment"));

        assertTrue(skipEnrichment.getCache().skipEnrichment());

        CLIArgumentParser thinOptions = parse("--src-thin", "127.0.0.1:10800,127.0.0.1:10801",
            "--dest-thin-config", "dest-thin.xml");

        assertNotNull(thinOptions.get("--src-thin"));
        assertEquals("dest-thin.xml", thinOptions.get("--dest-thin-config"));

        IgniteToIgniteMigrationConfiguration explicit = configuration(parse(
            "--src-client-node-config", "src.xml", "--dest-client-node-config", "dest.xml", "--read-threads", "3"));

        assertEquals(3, explicit.getCacheData().readThreads());
    }

    /** CLI flags override XML values when explicitly specified. */
    @Test
    public void testXmlConfigurationWithCliOverride() throws Exception {
        CLIArgumentParser options = parse("--src-client-node-config", "src.xml",
            "--dest-client-node-config", "dest.xml", "--config", "migration/migration-cfg.xml",
            "--batch-size", "512", "--read-threads", "2");

        IgniteToIgniteMigrationConfiguration cfg = configuration(options);

        try (GenericApplicationContext ctx = context("migration/migration-cfg.xml")) {
            Map<String, IgniteToIgniteMigrationConfiguration> beans =
                ctx.getBeansOfType(IgniteToIgniteMigrationConfiguration.class);

            IgniteToIgniteMigrationConfiguration xmlCfg = beans.values().iterator().next();

            xmlCfg.getCache().setSkipEnrichment(true);

            Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> transformer = Function.identity();
            xmlCfg.getCache().setCacheConfigurationTransformer(transformer);

            IgniteToIgniteMigrationCommandLine.merge(cfg, xmlCfg, options);

            assertFalse(cfg.moveDataStructures());
            assertTrue(cfg.getCache().skipEnrichment());

            assertTrue(cfg.getCacheData().skipConflictVersion());
            assertEquals(2, cfg.getCacheData().readThreads());
            assertEquals(8, cfg.getCacheData().writeThreads());
            assertEquals(128, cfg.getCacheData().queueCapacity());

            assertEquals(1, cfg.getMetastorage().filters().size());
            assertEquals(java.util.List.of("migration.key"), cfg.getMetastorage().includedKeys());
            assertEquals(java.util.List.of("migration.prefix."), cfg.getMetastorage().includedPrefixes());

            assertSame(transformer, cfg.getCache().cacheConfigurationTransformer());
        }

        // CLI-specified value takes precedence
        assertEquals(512, cfg.getCacheData().batchSize());

        CLIArgumentParser noCreateOptions = parse("--src-thin", "localhost:10800",
            "--dest-thin", "localhost:10801", "--no-cache-create");
        IgniteToIgniteMigrationConfiguration noCreateCfg = configuration(noCreateOptions);
        IgniteToIgniteMigrationConfiguration xmlCfg = new IgniteToIgniteMigrationConfiguration();

        IgniteToIgniteMigrationCommandLine.merge(noCreateCfg, xmlCfg, noCreateOptions);

        assertTrue(noCreateCfg.getCache().noCacheCreate());

        CLIArgumentParser moveOptions = parse("--src-thin", "localhost:10800",
            "--dest-thin", "localhost:10801", "--move-data-structures", "true");

        IgniteToIgniteMigrationConfiguration moveCfg = configuration(moveOptions);

        xmlCfg.setMoveDataStructures(false);
        xmlCfg.setOverwriteDataStructures(true);

        IgniteToIgniteMigrationCommandLine.merge(moveCfg, xmlCfg, moveOptions);

        assertTrue(moveCfg.moveDataStructures());
        assertTrue(moveCfg.overwriteDataStructures());
    }

    /** CLI streamer options override XML settings while retaining its receiver and other settings. */
    @Test
    public void testDataStreamerXmlAndCliSettings() throws Exception {
        startClusters();

        dest.createCache(new CacheConfiguration<>("streamer-settings"));

        for (boolean cliEnables : List.of(false, true)) {
            List<String> args = new ArrayList<>(DEFAULT_CONNECTION_ARGS);

            args.addAll(List.of("--config", "migration/migration-cfg.xml", "--per-node-buffer-size", "7", "--timeout", "5000"));

            if (cliEnables) {
                args.add("--use-data-streamer");
                args.add("--allow-overwrite");
            }

            CLIArgumentParser options = parse(args.toArray(new String[0]));

            IgniteToIgniteMigrationConfiguration cfg = configuration(options);
            IgniteToIgniteMigrationConfiguration xmlCfg = new IgniteToIgniteMigrationConfiguration();

            xmlCfg.getCacheData().setUseDataStreamer(!cliEnables);

            xmlCfg.getCacheData().setDataStreamerConfiguration(streamer -> {
                streamer.receiver(new TestStreamReceiver());
                streamer.keepBinary(true);
                streamer.perNodeBufferSize(33);
            });

            IgniteToIgniteMigrationCommandLine.merge(cfg, xmlCfg, options);

            assertTrue(cfg.getCacheData().useDataStreamer());

            try (IgniteDataStreamer<Object, Object> streamer = dest.dataStreamer("streamer-settings")) {
                cfg.getCacheData().dataStreamerConfiguration().accept(streamer);

                assertEquals(7, streamer.perNodeBufferSize());
                assertEquals(5000, streamer.timeout());
                assertTrue(streamer.keepBinary());

                streamer.addData(cliEnables ? 1 : 0, "value");
            }

            assertEquals("receiver-value", dest.cache("streamer-settings").get(cliEnables ? 1 : 0));
        }

        CLIArgumentParser opts = parse("--src-thin", "src:10800", "--dest-client-node-config", "dest.xml",
            "--config", "migration/migration-cfg.xml", "--timeout", "5000");

        assertThrows(IllegalArgumentException.class, () -> IgniteToIgniteMigrationCommandLine.merge(
            configuration(opts), new IgniteToIgniteMigrationConfiguration(), opts));
    }

    /** Streamer settings can be supplied through CLI when the XML enables streaming. */
    @Test
    public void testMigrateWithXmlDataStreamerAndCliSettings() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("xml-streamer")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", "migration/source.xml",
            "--dest-client-node-config", "migration/destination.xml",
            "--config", "migration/migration.xml", "--timeout", "5000"));

        assertEquals("value", dest.cache("xml-streamer").get(1));
    }

    /** Thick-client migration can use DataStreamer and a destination-aware cache transformer from the CLI. */
    @Test
    public void testMigrateWithDataStreamerAndRenamer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--skip-cdc-info", "--skip-expire-time", "--batch-size", "3",
            "--use-data-streamer", "--allow-overwrite", "--per-node-buffer-size", "7",
            "--per-node-parallel-operations", "2", "--per-thread-buffer-size", "2",
            "--timeout", "5000", "--auto-flush-frequency", "100",
            "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=copy-"));

        assertEquals("value", dest.cache("copy-cli").get(1));
    }

    /** The command line supports Function cache configuration transformers. */
    @Test
    public void testCacheConfigurationTransformer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("function-cli")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
            "--dest-client-node-config", getClass().getResource("/migration/destination.xml").toExternalForm(),
            "--skip-cdc-info", "--cache-config-transformer", TestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=function-"));

        assertEquals("value", dest.cache("function-function-cli").get(1));
    }

    /** A destination-aware transformer is supported with a thin destination. */
    @Test
    public void testBiCacheConfigurationTransformer() throws Exception {
        startClusters();

        src.createCache(new CacheConfiguration<Integer, String>("thin-bi-function")).put(1, "value");

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-thin", thinAddress(SRC + "-0"), "--dest-thin", thinAddress(DEST + "-0"),
            "--cache-config-transformer", BiTestTransformer.class.getName(),
            "--cache-config-transformer-parameters", "prefix=thin-"));

        assertEquals("value", dest.cache("thin-thin-bi-function").get(1));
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

        commandLineDestination = ThickClientIgniteMigrationEndpoint.create(getConfiguration(DEST + "-writer").setClientMode(true));

        try {
            assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
                "--src-client-node-config", getClass().getResource("/migration/source.xml").toExternalForm(),
                "--destination", CustomConsumer.class.getName(),
                "--config", getClass().getResource("/migration/migration-cfg.xml").toExternalForm(),
                "--skip-cdc-info", "--skip-expire-time"));
        }
        finally {
            commandLineDestination = null;
        }

        assertEquals("value", dest.cache("custom-destination").get(1));
    }

    /** */
    private static void invalid(String msg, String... args) {
        List<String> all = new ArrayList<>(DEFAULT_CONNECTION_ARGS);

        all.addAll(Arrays.asList(args));

        IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () -> parse(all.toArray(new String[0])));

        assertTrue(err.getMessage(), err.getMessage().contains(msg));
    }

    /** Receiver used to verify that CLI streamer settings do not replace the XML receiver. */
    private static class TestStreamReceiver implements StreamReceiver<Object, Object> {
        /** */
        private static final long serialVersionUID = 0L;

        /** {@inheritDoc} */
        @Override public void receive(IgniteCache<Object, Object> cache, Collection<Map.Entry<Object, Object>> entries) {
            for (Map.Entry<Object, Object> entry : entries)
                cache.put(entry.getKey(), "receiver-" + entry.getValue());
        }
    }

    /** Configurable destination-aware transformer used by the CLI test. */
    public static class BiTestTransformer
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
    public static class TestTransformer implements Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> {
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

    /** Custom destination that delegates to the fixture's thick-client endpoint. */
    public static class CustomConsumer implements IgniteMigrationConsumer<Object> {
        /** Wrapped destination endpoint. */
        private final IgniteMigrationConsumer<?> delegate = commandLineDestination;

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
        @Override public <ENTITY> void accept(IgniteMigrationCategory category, ENTITY entity) {
            delegate.accept(category, entity);
        }
    }
}
