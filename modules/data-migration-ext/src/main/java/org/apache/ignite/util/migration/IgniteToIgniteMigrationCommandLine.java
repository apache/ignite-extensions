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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.IgniteSystemProperties;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgument;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgumentParser;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.util.migration.category.cache.configuration.CacheMigrationConfiguration;
import org.apache.ignite.util.migration.category.cache.data.CacheDataMigrationConfiguration;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientIgniteMigrationEndpoint;
import org.jetbrains.annotations.Nullable;
import org.springframework.beans.factory.xml.XmlBeanDefinitionReader;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.io.UrlResource;

import static org.apache.ignite.internal.IgniteVersionUtils.COPYRIGHT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER;
import static org.apache.ignite.internal.commandline.argument.parser.CLIArgument.CLIArgumentBuilder.optionalArgument;
import static org.apache.ignite.startup.cmdline.CommandLineStartup.isHelp;

/** Command-line application entry point. */
public class IgniteToIgniteMigrationCommandLine {
    /** Whether startup banner output is suppressed. */
    private static final boolean QUIET = IgniteSystemProperties.getBoolean(IgniteSystemProperties.IGNITE_QUIET);

    /** DataStreamer options in application order. */
    private static final List<Setting<IgniteDataStreamer<Object, Object>, ?>> STREAMER_OPTIONS = List.of(
        flag("allow-overwrite", IgniteDataStreamer::allowOverwrite),
        streamerArgument("per-node-buffer-size", 1, IgniteDataStreamer::perNodeBufferSize),
        streamerArgument("per-node-parallel-operations", 1, IgniteDataStreamer::perNodeParallelOperations),
        streamerArgument("per-thread-buffer-size", 1, IgniteDataStreamer::perThreadBufferSize),
        streamerArgument("timeout", -1, IgniteDataStreamer::timeout),
        streamerArgument("auto-flush-frequency", 0, IgniteDataStreamer::autoFlushFrequency)
    );

    /** Migration properties. Unlike flags, move-data-structures takes an explicit value. */
    private static final List<Setting<IgniteMigrationConfiguration, ?>> MIGRATION_PROPERTIES = List.of(
        flag("no-binary-metadata-create", IgniteMigrationConfiguration::setNoBinaryMetadataCreate),
        flag("no-mappings-create", IgniteMigrationConfiguration::setNoMappingsCreate),
        flag("overwrite-data-structures", IgniteMigrationConfiguration::setOverwriteDataStructures),
        new Setting<>(optionalArgument("--move-data-structures", String.class).withUsage("true or false").build(), (cfg, val) -> {
            if (!"true".equalsIgnoreCase(val) && !"false".equalsIgnoreCase(val))
                throw new IllegalArgumentException("Expected true or false for '--move-data-structures'.");

            cfg.setMoveDataStructures(Boolean.parseBoolean(val));
        })
    );

    /** Cache selection properties. */
    private static final List<Setting<CacheMigrationConfiguration, ?>> CACHE_PROPERTIES = List.of(
        flag("no-cache-create", CacheMigrationConfiguration::setNoCacheCreate),
        flag("skip-cache-config-enrichment", CacheMigrationConfiguration::setSkipEnrichment),
        flag("create-cache-if-not-exists", CacheMigrationConfiguration::setCreateCacheIfNotExists),
        new Setting<>(text("cache-group-names", "group1,group2,..."),
            (cfg, val) -> cfg.setCacheGroupNames(Arrays.asList(val.split(",", -1))))
    );

    /** Cache data properties. */
    private static final List<Setting<CacheDataMigrationConfiguration, ?>> DATA_PROPERTIES = List.of(
        flag("skip-expire-time", CacheDataMigrationConfiguration::setSkipExpireTime),
        flag("skip-cdc-info", CacheDataMigrationConfiguration::setSkipConflictVersion),
        flag("use-data-streamer", CacheDataMigrationConfiguration::setUseDataStreamer),
        integer("batch-size", CacheDataMigrationConfiguration::setBatchSize),
        integer("read-threads", CacheDataMigrationConfiguration::setReadThreads),
        integer("write-threads", CacheDataMigrationConfiguration::setWriteThreads),
        integer("read-limit-in-sec", CacheDataMigrationConfiguration::setReadLimitInSec),
        integer("write-limit-in-sec", CacheDataMigrationConfiguration::setWriteLimitInSec),
        integer("queue-capacity", CacheDataMigrationConfiguration::setQueueCapacity)
    );

    /** @param args Application arguments. */
    public static void main(String[] args) {
        System.exit(run(args));
    }

    /**
     * @param args Application arguments.
     * @return Result code.
     */
    static int run(String... args) {
        if (Arrays.asList(args).contains("--help") || args.length == 1 && isHelp(args[0])) {
            usage();

            return 0;
        }

        try {
            CLIArgumentParser options = parse(args);

            if (!QUIET) {
                X.println("Apache Ignite Data Migration, ver. " + VER);
                X.println(COPYRIGHT);
                X.println();
            }

            try (GenericApplicationContext cfgCtx = context(options.get("--config"));
                 GenericApplicationContext srcCtx = connectionContext(options, "src");
                 GenericApplicationContext destCtx = connectionContext(options, "dest")) {

                IgniteMigrationConfiguration cfg = configuration(options, cfgCtx == null ? new IgniteMigrationConfiguration() :
                    bean(cfgCtx, IgniteMigrationConfiguration.class, "migration configuration"));

                IgniteConfiguration srcCfg = options.get("--src-client-node-config") != null
                    ? nodeConfiguration(srcCtx, "source")
                    : null;

                IgniteConfiguration destCfg = options.get("--dest-client-node-config") != null
                    ? nodeConfiguration(destCtx, "destination")
                    : null;

                ClientConfiguration srcClientCfg = srcCfg == null
                    ? thinConfiguration(options, "src", srcCtx)
                    : null;

                ClientConfiguration destClientCfg = destCfg == null && options.get("--destination") == null
                    ? thinConfiguration(options, "dest", destCtx)
                    : null;

                if (srcCfg != null)
                    U.initWorkDir(srcCfg);
                else if (srcClientCfg.getLogger() == null && destCfg != null)
                    U.initWorkDir(destCfg);

                IgniteConfiguration nodeCfg = srcCfg == null ? destCfg : srcCfg;
                IgniteLogger clientLog = srcClientCfg == null ? null : srcClientCfg.getLogger();

                if (clientLog == null && destClientCfg != null)
                    clientLog = destClientCfg.getLogger();

                IgniteLogger log = srcCfg != null || clientLog == null && nodeCfg != null
                    ? U.initLogger(nodeCfg, "data-migration")
                    : U.initLogger(clientLog, "data-migration", UUID.randomUUID(), U.defaultWorkDirectory());

                cfg.logger(log);

                if (srcClientCfg != null)
                    srcClientCfg.setLogger(log);

                if (destClientCfg != null)
                    destClientCfg.setLogger(log);

                configureCacheConfigurationTransformer(options, cfg, destCfg);

                IgniteMigrationOrigin<?> src = srcCfg != null
                    ? ThickClientIgniteMigrationEndpoint.create(srcCfg)
                    : ThinClientIgniteMigrationEndpoint.create(srcClientCfg);

                IgniteMigrationConsumer<?> dest;

                if (destCfg != null)
                    dest = ThickClientIgniteMigrationEndpoint.create(destCfg);
                else if (options.get("--destination") != null) {
                    dest = (IgniteMigrationConsumer<?>)Class.forName(options.get("--destination"))
                        .getDeclaredConstructor().newInstance();
                }
                else
                    dest = ThinClientIgniteMigrationEndpoint.create(destClientCfg);

                IgniteToIgniteMigration.start(src, dest, cfg);
            }

            return 0;
        }
        catch (Throwable e) {
            X.error("Ignite to Ignite migration failed: " + e.getMessage());

            e.printStackTrace(System.err);

            return 1;
        }
    }

    /** */
    static CLIArgumentParser parse(String... args) {
        CLIArgumentParser parser = argumentParser();

        parser.parse(Arrays.asList(args).listIterator());

        checkConnection(parser, "source", "src-client-node-config", "src-thin", "src-thin-config");
        checkConnection(parser, "destination", "dest-client-node-config", "dest-thin", "dest-thin-config", "destination");

        if (parser.get("--cache-config-transformer-parameters") != null && parser.get("--cache-config-transformer") == null)
            throw new IllegalArgumentException("Transformer parameters require '--cache-config-transformer'.");

        return parser;
    }

    /** Creates the parser used for both argument parsing and help. */
    private static CLIArgumentParser argumentParser() {
        List<CLIArgument<?>> descriptors = new ArrayList<>();

        for (String prefix : List.of("src", "dest")) {
            descriptors.add(text(prefix + "-client-node-config", "IgniteConfiguration XML file"));
            descriptors.add(text(prefix + "-thin", "host:port[,host:port,...]"));
            descriptors.add(text(prefix + "-thin-config", "ClientConfiguration XML file"));
        }

        descriptors.add(text("destination", "Custom IgniteMigrationConsumer class name"));
        descriptors.add(text("config", "IgniteMigrationConfiguration XML file"));
        descriptors.add(text("cache-config-transformer", "Cache configuration transformer class name"));
        descriptors.add(text("cache-config-transformer-parameters", "key=value[,key=value,...]"));

        for (var props : List.of(MIGRATION_PROPERTIES, CACHE_PROPERTIES, DATA_PROPERTIES, STREAMER_OPTIONS))
            props.forEach(prop -> descriptors.add(prop.arg()));

        return new CLIArgumentParser(Collections.emptyList(), descriptors, null);
    }

    /** Non-empty string argument. */
    private static CLIArgument<String> text(String name, String usage) {
        return optionalArgument("--" + name, String.class).withUsage(usage).withValidator((arg, val) -> {
            if (val.isEmpty())
                throw new IllegalArgumentException("Missing value for '" + arg + "'.");
        }).build();
    }

    /** An absent flag must not override XML settings. */
    private static <T> Setting<T, Boolean> flag(String name, BiConsumer<T, Boolean> setter) {
        return new Setting<>(optionalArgument("--" + name, Boolean.class).withUsage(name.replace('-', ' '))
            .withDefault((Boolean)null).build(), setter);
    }

    /** Integer setting validated by the migration configuration. */
    private static <T> Setting<T, Integer> integer(String name, BiConsumer<T, Integer> setter) {
        return new Setting<>(optionalArgument("--" + name, Integer.class).withUsage(name.replace('-', ' ')).build(), setter);
    }

    /** DataStreamer integer argument with the same bounds as the streamer API. */
    private static <T> Setting<T, Integer> streamerArgument(String name, int min, BiConsumer<T, Integer> setter) {
        return new Setting<>(optionalArgument("--" + name, Integer.class).withUsage("DataStreamer " + name.replace('-', ' '))
            .withValidator((arg, val) -> {
                if (val < min)
                    throw new IllegalArgumentException("Invalid DataStreamer setting: '" + arg + "'.");
            }).build(), setter);
    }

    /** Requires exactly one connection option. */
    private static void checkConnection(CLIArgumentParser parser, String role, String... names) {
        if (Arrays.stream(names).filter(name -> parser.get("--" + name) != null).count() != 1)
            throw new IllegalArgumentException("Specify exactly one " + role + " connection option: " + Arrays.toString(names));
    }

    /** Applies explicit CLI settings over the defaults or the Spring bean. */
    static IgniteMigrationConfiguration configuration(CLIArgumentParser options, IgniteMigrationConfiguration cfg) {
        CacheDataMigrationConfiguration data = cfg.getCacheData();

        MIGRATION_PROPERTIES.forEach(prop -> prop.apply(options, cfg));
        CACHE_PROPERTIES.forEach(prop -> prop.apply(options, cfg.getCache()));
        DATA_PROPERTIES.forEach(prop -> prop.apply(options, data));

        if (!data.useDataStreamer() && STREAMER_OPTIONS.stream().anyMatch(prop -> options.get(prop.arg()) != null))
            throw new IllegalArgumentException("DataStreamer settings require '--use-data-streamer' or XML configuration.");

        if (data.useDataStreamer() && options.get("--dest-client-node-config") == null)
            throw new IllegalArgumentException("DataStreamer requires '--dest-client-node-config'.");

        if (data.useDataStreamer()) {
            data.setDataStreamerConfiguration(data.dataStreamerConfiguration().andThen(streamer ->
                STREAMER_OPTIONS.forEach(prop -> prop.apply(options, streamer))));
        }

        cfg.validate();

        return cfg;
    }

    /** Loads a connection XML context, or returns {@code null} for direct-address/custom endpoints. */
    private static @Nullable GenericApplicationContext connectionContext(CLIArgumentParser options, String prefix) throws Exception {
        String path = options.get("--" + prefix + "-client-node-config");

        if (path == null)
            path = options.get("--" + prefix + "-thin-config");

        return context(path);
    }

    /** Creates a thin-client connection configuration from addresses or a Spring XML bean. */
    static ClientConfiguration thinConfiguration(CLIArgumentParser options, String prefix, GenericApplicationContext ctx) {
        String addrsStr = options.get("--" + prefix + "-thin");

        if (addrsStr != null) {
            String[] addrs = Arrays.stream(addrsStr.split(",", -1)).map(String::trim).toArray(String[]::new);

            if (Arrays.stream(addrs).anyMatch(String::isEmpty))
                throw new IllegalArgumentException("Thin-client addresses must be non-empty and comma-separated.");

            return new ClientConfiguration().setAddresses(addrs);
        }

        return bean(ctx, ClientConfiguration.class, prefix + " thin-client configuration");
    }

    /** */
    static @Nullable GenericApplicationContext context(@Nullable String path) throws Exception {
        if (path == null)
            return null;

        GenericApplicationContext ctx = new GenericApplicationContext();

        try {
            new XmlBeanDefinitionReader(ctx).loadBeanDefinitions(new UrlResource(U.resolveSpringUrl(path)));

            ctx.refresh();

            return ctx;
        }
        catch (Exception e) {
            ctx.close();

            throw e;
        }
    }

    /** */
    static IgniteConfiguration nodeConfiguration(GenericApplicationContext ctx, String role) {
        Map<String, IgniteConfiguration> beans = ctx.getBeansOfType(IgniteConfiguration.class);

        if (beans.size() != 1)
            throw new IllegalArgumentException("Expected exactly one IgniteConfiguration bean for " + role + '.');

        return new IgniteConfiguration(beans.values().iterator().next()).setClientMode(true)
            .setIgniteInstanceName("migration-" + role + '-' + UUID.randomUUID());
    }

    /** Configures a cache transformer Function or a destination-aware BiFunction. */
    @SuppressWarnings("unchecked")
    private static void configureCacheConfigurationTransformer(
        CLIArgumentParser options,
        IgniteMigrationConfiguration cfg,
        IgniteConfiguration destCfg
    ) throws Exception {
        if (options.get("--cache-config-transformer") == null)
            return;

        Object transformer = Class.forName(options.get("--cache-config-transformer")).getDeclaredConstructor().newInstance();

        Map<String, String> params = new HashMap<>();

        String transformerParams = options.get("--cache-config-transformer-parameters");

        if (transformerParams != null) {
            for (String param : transformerParams.split(",", -1)) {
                String[] pair = param.split("=", 2);

                if (pair.length != 2 || pair[0].isEmpty() || params.putIfAbsent(pair[0], pair[1]) != null)
                    throw new IllegalArgumentException("Invalid or duplicate transformer parameter: " + param + '.');
            }
        }

        if (!params.isEmpty())
            transformer.getClass().getMethod("configure", Map.class).invoke(transformer, params);

        if (transformer instanceof Function) {
            cfg.getCache().setCacheConfigurationTransformer(
                (Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>>)transformer);
        }
        else if (transformer instanceof BiFunction) {
            BiFunction<IgniteConfiguration, CacheConfiguration<?, ?>, CacheConfiguration<?, ?>> biTransformer =
                (BiFunction<IgniteConfiguration, CacheConfiguration<?, ?>, CacheConfiguration<?, ?>>)transformer;

            cfg.getCache().setCacheConfigurationTransformer(cacheCfg -> biTransformer.apply(destCfg, cacheCfg));
        }
        else
            throw new IllegalArgumentException("Cache transformer must implement Function or BiFunction.");

        if (cfg.logger().isInfoEnabled()) {
            cfg.logger().info("Configured cache configuration transformer [class=" + transformer.getClass().getName() +
                ", parameters=" + params + "].");
        }
    }

    /** */
    private static <T> T bean(GenericApplicationContext ctx, Class<T> type, String role) {
        Map<String, T> beans = ctx.getBeansOfType(type);

        if (beans.size() != 1) {
            throw new IllegalArgumentException("Expected exactly one " + type.getSimpleName() + " bean for " + role
                + ", found " + beans.size() + '.');
        }

        return beans.values().iterator().next();
    }

    /** */
    private static void usage() {
        X.println("Specify exactly one source and one destination connection option.",
            "A null default means the option was not supplied; XML or migration defaults apply.",
            "--help displays this message.", argumentParser().usage());
    }

    /** Parser descriptor and the setter to call when the option is supplied. */
    private record Setting<T, V>(CLIArgument<V> arg, BiConsumer<T, V> setter) {
        /** Applies the parsed value without overriding an omitted setting. */
        void apply(CLIArgumentParser options, T target) {
            V val = options.get(arg);

            if (val != null)
                setter.accept(target, val);
        }
    }
}
