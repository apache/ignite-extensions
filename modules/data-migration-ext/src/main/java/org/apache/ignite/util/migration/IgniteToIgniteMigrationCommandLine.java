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
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.ObjIntConsumer;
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
import org.springframework.beans.BeanWrapper;
import org.springframework.beans.MethodInvocationException;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.context.support.GenericXmlApplicationContext;
import org.springframework.core.io.UrlResource;

import static org.apache.ignite.internal.IgniteVersionUtils.COPYRIGHT;
import static org.apache.ignite.internal.IgniteVersionUtils.VER;
import static org.apache.ignite.internal.commandline.argument.parser.CLIArgument.CLIArgumentBuilder.optionalArgument;
import static org.apache.ignite.startup.cmdline.CommandLineStartup.isHelp;
import static org.springframework.beans.BeanUtils.getPropertyDescriptors;
import static org.springframework.beans.PropertyAccessorFactory.forBeanPropertyAccess;
import static org.springframework.util.Assert.isTrue;

/** Command-line application entry point. */
public class IgniteToIgniteMigrationCommandLine {
    /** Whether startup banner output is suppressed. */
    private static final boolean QUIET = IgniteSystemProperties.getBoolean(IgniteSystemProperties.IGNITE_QUIET);

    /** Boolean properties that take an explicit value instead of a flag. */
    private static final Set<String> BOOLEAN_VALUE_FIELDS = Set.of("moveDataStructures");

    /** Streamer methods do not follow the JavaBeans setter convention. */
    private static final Map<CLIArgument<Integer>, ObjIntConsumer<IgniteDataStreamer<?, ?>>> STREAMER_OPTIONS = new LinkedHashMap<>();

    /** CLI arguments keyed by Spring property path, just like the migration XML. */
    private static final Map<String, CLIArgument<?>> SETTINGS = new LinkedHashMap<>();

    static {
        registerSettings("", IgniteMigrationConfiguration.class);
        registerSettings("cache.", CacheMigrationConfiguration.class);
        registerSettings("cacheData.", CacheDataMigrationConfiguration.class);

        STREAMER_OPTIONS.put(streamerArgument("per-node-buffer-size", 1), IgniteDataStreamer::perNodeBufferSize);
        STREAMER_OPTIONS.put(streamerArgument("per-node-parallel-operations", 1), IgniteDataStreamer::perNodeParallelOperations);
        STREAMER_OPTIONS.put(streamerArgument("per-thread-buffer-size", 1), IgniteDataStreamer::perThreadBufferSize);
        STREAMER_OPTIONS.put(streamerArgument("timeout", -1), IgniteDataStreamer::timeout);
        STREAMER_OPTIONS.put(streamerArgument("auto-flush-frequency", 0), IgniteDataStreamer::autoFlushFrequency);
    }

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
            X.println("Specify exactly one source and one destination connection option.",
                "A null default means the option was not supplied; XML or migration defaults apply.",
                "--help displays this message.", argumentParser().usage());

            return 0;
        }

        try {
            CLIArgumentParser options = parse(args);

            if (!QUIET)
                X.println("Apache Ignite Data Migration, ver. " + VER, COPYRIGHT, "");

            try (GenericApplicationContext cfgCtx = context(options.get("--config"));
                 GenericApplicationContext srcCtx = connectionContext(options, "src");
                 GenericApplicationContext destCtx = connectionContext(options, "dest")) {

                IgniteMigrationConfiguration cfg = configuration(options, cfgCtx == null ? new IgniteMigrationConfiguration() :
                    bean(cfgCtx, IgniteMigrationConfiguration.class, "migration configuration"));

                var srcCfg = options.get("--src-client-node-config") != null ? nodeConfiguration(srcCtx, "source") : null;
                var destCfg = options.get("--dest-client-node-config") != null ? nodeConfiguration(destCtx, "destination") : null;

                String destCls = options.get("--destination");

                ClientConfiguration srcClientCfg = srcCfg == null ? thinConfiguration(options, "src", srcCtx) : null;
                ClientConfiguration destClientCfg = destCfg == null && destCls == null ? thinConfiguration(options, "dest", destCtx) : null;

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
                else if (destCls != null)
                    dest = (IgniteMigrationConsumer<?>)Class.forName(destCls).getDeclaredConstructor().newInstance();
                else
                    dest = ThinClientIgniteMigrationEndpoint.create(destClientCfg);

                IgniteToIgniteMigration.start(src, dest, cfg);
            }

            return 0;
        }
        catch (Exception e) {
            X.error("Ignite to Ignite migration failed: " + e);

            return 1;
        }
    }

    /** */
    static CLIArgumentParser parse(String... args) {
        CLIArgumentParser parser = argumentParser();

        parser.parse(Arrays.asList(args).listIterator());

        checkConnection(parser, "source", "src-client-node-config", "src-thin", "src-thin-config");
        checkConnection(parser, "destination", "dest-client-node-config", "dest-thin", "dest-thin-config", "destination");

        isTrue(parser.get("--cache-config-transformer-parameters") == null || parser.get("--cache-config-transformer") != null,
            "Transformer parameters require '--cache-config-transformer'.");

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
        descriptors.add(text("cache-group-names", "group1,group2,..."));
        descriptors.add(text("cache-config-transformer", "Cache configuration transformer class name"));
        descriptors.add(text("cache-config-transformer-parameters", "key=value[,key=value,...]"));

        descriptors.addAll(SETTINGS.values());
        descriptors.add(option("allowOverwrite", boolean.class));
        descriptors.addAll(STREAMER_OPTIONS.keySet());

        return new CLIArgumentParser(List.of(), descriptors, null);
    }

    /** Non-empty string argument. */
    private static CLIArgument<String> text(String name, String usage) {
        return optionalArgument("--" + name, String.class).withUsage(usage)
            .withValidator((arg, val) -> isTrue(!val.isEmpty(), "Missing value for '" + arg + "'.")).build();
    }

    /** Requires exactly one connection option. */
    private static void checkConnection(CLIArgumentParser parser, String role, String... names) {
        if (Arrays.stream(names).filter(name -> parser.get("--" + name) != null).count() != 1)
            throw new IllegalArgumentException("Specify exactly one " + role + " connection option: " + Arrays.toString(names));
    }

    /** Applies explicit CLI settings over the defaults or the Spring bean. */
    static IgniteMigrationConfiguration configuration(CLIArgumentParser options, IgniteMigrationConfiguration cfg) {
        BeanWrapper bean = forBeanPropertyAccess(cfg);

        try {
            SETTINGS.forEach((path, arg) -> Optional.ofNullable(options.get(arg)).ifPresent(val -> bean.setPropertyValue(path, val)));
        }
        catch (MethodInvocationException e) {
            throw new IllegalArgumentException(e.getMostSpecificCause());
        }

        String grps = options.get("--cache-group-names");

        if (grps != null)
            cfg.getCache().setCacheGroupNames(Arrays.asList(grps.split(",", -1)));

        CacheDataMigrationConfiguration data = cfg.getCacheData();
        boolean overwrite = Boolean.TRUE.equals(options.get("--allow-overwrite"));

        if (data.useDataStreamer()) {
            isTrue(options.get("--dest-client-node-config") != null, "DataStreamer requires '--dest-client-node-config'.");

            data.setDataStreamerConfiguration(data.dataStreamerConfiguration().andThen(s -> {
                if (overwrite)
                    s.allowOverwrite(true);

                STREAMER_OPTIONS.forEach((arg, setter) ->
                    Optional.ofNullable(options.<Integer>get(arg)).ifPresent(val -> setter.accept(s, val)));
            }));
        }
        else if (overwrite || STREAMER_OPTIONS.keySet().stream().anyMatch(arg -> options.get(arg) != null))
            throw new IllegalArgumentException("DataStreamer settings require '--use-data-streamer' or XML configuration.");

        cfg.validate();

        return cfg;
    }

    /** Loads a connection XML context, or returns {@code null} for direct-address/custom endpoints. */
    private static @Nullable GenericApplicationContext connectionContext(CLIArgumentParser options, String prefix) throws Exception {
        String path = options.get("--" + prefix + "-client-node-config");

        return context(path != null ? path : options.get("--" + prefix + "-thin-config"));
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
        return path == null ? null : new GenericXmlApplicationContext(new UrlResource(U.resolveSpringUrl(path)));
    }

    /** */
    static IgniteConfiguration nodeConfiguration(GenericApplicationContext ctx, String role) {
        return new IgniteConfiguration(bean(ctx, IgniteConfiguration.class, role)).setClientMode(true)
            .setIgniteInstanceName("migration-" + role + '-' + UUID.randomUUID());
    }

    /** Configures a cache transformer Function or a destination-aware BiFunction. */
    @SuppressWarnings("unchecked")
    private static void configureCacheConfigurationTransformer(
        CLIArgumentParser options,
        IgniteMigrationConfiguration cfg,
        IgniteConfiguration destCfg
    ) throws Exception {
        String cls = options.get("--cache-config-transformer");

        if (cls == null)
            return;

        Object transformer = Class.forName(cls).getDeclaredConstructor().newInstance();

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

        if (transformer instanceof Function fn)
            cfg.getCache().setCacheConfigurationTransformer(fn);
        else if (transformer instanceof BiFunction fn)
            cfg.getCache().setCacheConfigurationTransformer(cacheCfg -> (CacheConfiguration<?, ?>)fn.apply(destCfg, cacheCfg));
        else
            throw new IllegalArgumentException("Cache transformer must implement Function or BiFunction.");

        if (cfg.logger().isInfoEnabled())
            cfg.logger().info("Configured cache configuration transformer [class=" + cls + ", parameters=" + params + "].");
    }

    /** */
    private static <T> T bean(GenericApplicationContext ctx, Class<T> type, String role) {
        Map<String, T> beans = ctx.getBeansOfType(type);

        if (beans.size() != 1)
            throw new IllegalArgumentException("Expected exactly one " + type.getSimpleName() + " bean for " + role + '.');

        return beans.values().iterator().next();
    }

    /** Derives CLI options from writable migration properties, preserving legacy option names. */
    private static void registerSettings(String prefix, Class<?> cls) {
        for (var prop : getPropertyDescriptors(cls)) {
            Class<?> type = prop.getPropertyType();

            if (prop.getWriteMethod() != null && (type == boolean.class || type == int.class))
                SETTINGS.put(prefix + prop.getName(), option(prop.getName(), type));
        }
    }

    /** Preserve CLI aliases and leave omitted settings to XML or configuration defaults. */
    private static CLIArgument<?> option(String prop, Class<?> type) {
        String name = switch (prop) {
            case "skipConflictVersion" -> "skip-cdc-info";
            case "skipEnrichment" -> "skip-cache-config-enrichment";
            default -> prop.replaceAll("[A-Z]", "-$0").toLowerCase(Locale.ROOT);
        };

        if (BOOLEAN_VALUE_FIELDS.contains(prop)) {
            return optionalArgument("--" + name, String.class).withUsage("true or false").withValidator((arg, val) ->
                isTrue("true".equalsIgnoreCase(val) || "false".equalsIgnoreCase(val), "Expected true or false for " + arg)).build();
        }

        return optionalArgument("--" + name, type).withUsage(name.replace('-', ' ')).withDefault(p -> null).build();
    }

    /** Validates the lower bound before connecting to the destination. */
    private static CLIArgument<Integer> streamerArgument(String name, int min) {
        return optionalArgument("--" + name, int.class).withUsage("DataStreamer " + name.replace('-', ' '))
            .withValidator((arg, val) -> isTrue(val >= min, "Invalid DataStreamer setting: '" + arg + "'.")).build();
    }
}
