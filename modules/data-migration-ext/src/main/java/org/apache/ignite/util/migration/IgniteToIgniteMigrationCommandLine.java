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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Consumer;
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
import org.apache.ignite.util.migration.category.metastorage.MetastorageMigrationConfiguration;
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

    /** Boolean switches. */
    private static final Set<String> FLAGS = new HashSet<>(Arrays.asList(
        "no-cache-create", "create-cache-if-not-exists", "no-binary-metadata-create",
        "no-mappings-create", "skip-expire-time", "skip-cdc-info", "use-data-streamer",
        "allow-overwrite", "overwrite-data-structures", "skip-cache-config-enrichment"));

    /** Data streamer settings. */
    private static final Set<String> STREAMER_OPTIONS = new HashSet<>(Arrays.asList(
        "allow-overwrite", "per-node-buffer-size", "per-node-parallel-operations", "per-thread-buffer-size",
        "timeout", "auto-flush-frequency"));

    /** Options requiring a value. */
    private static final Set<String> VALUES = new HashSet<>(Arrays.asList(
        "src-client-node-config", "src-thin", "src-thin-config", "dest-client-node-config", "dest-thin",
        "dest-thin-config", "config", "cache-group-names", "batch-size",
        "read-threads", "write-threads", "read-limit-in-sec", "write-limit-in-sec", "queue-capacity",
        "cache-config-transformer", "cache-config-transformer-parameters", "destination",
        "move-data-structures", "per-node-buffer-size", "per-node-parallel-operations", "per-thread-buffer-size",
        "timeout", "auto-flush-frequency"));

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
            Map<String, String> options = parse(args);

            IgniteToIgniteMigrationConfiguration cfg = configuration(options);

            if (options.containsKey("config")) {
                GenericApplicationContext cfgCtx = context(options.get("config"));

                try {
                    IgniteToIgniteMigrationConfiguration xmlCfg = bean(
                        cfgCtx,
                        IgniteToIgniteMigrationConfiguration.class,
                        "migration configuration"
                    );

                    merge(cfg, xmlCfg, options);
                }
                finally {
                    cfgCtx.close();
                }
            }

            if (!QUIET) {
                X.println("Apache Ignite Data Migration, ver. " + VER);
                X.println(COPYRIGHT);
                X.println();
            }

            if (cfg.getCacheData().useDataStreamer() && !options.containsKey("dest-client-node-config"))
                throw new IllegalArgumentException("DataStreamer requires '--dest-client-node-config'.");

            try (GenericApplicationContext srcCtx = connectionContext(options, "src");
                 GenericApplicationContext destCtx = connectionContext(options, "dest")) {

                IgniteConfiguration srcCfg = options.containsKey("src-client-node-config")
                    ? nodeConfiguration(srcCtx, "source")
                    : null;

                IgniteConfiguration destCfg = options.containsKey("dest-client-node-config")
                    ? nodeConfiguration(destCtx, "destination")
                    : null;

                ClientConfiguration srcClientCfg = srcCfg == null
                    ? thinConfiguration(options, "src", srcCtx)
                    : null;

                ClientConfiguration destClientCfg = destCfg == null && !options.containsKey("destination")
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
                else if (options.containsKey("destination"))
                    dest = (IgniteMigrationConsumer<?>)Class.forName(options.get("destination"))
                        .getDeclaredConstructor().newInstance();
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
    static Map<String, String> parse(String... args) {
        List<CLIArgument<?>> descriptors = new ArrayList<>();

        for (String name : FLAGS)
            descriptors.add(optionalArgument("--" + name, Boolean.class).build());

        for (String name : VALUES) {
            descriptors.add(optionalArgument("--" + name, String.class).withValidator((arg, val) -> {
                if (val.isEmpty())
                    throw new IllegalArgumentException("Missing value for '" + arg + "'.");
            }).build());
        }

        CLIArgumentParser parser = new CLIArgumentParser(Collections.emptyList(), descriptors, null);

        parser.parse(Arrays.asList(args).listIterator());

        Map<String, String> res = new LinkedHashMap<>();

        for (String name : FLAGS) {
            if (parser.<Boolean>get("--" + name))
                res.put(name, "true");
        }

        for (String name : VALUES) {
            String val = parser.get("--" + name);

            if (val != null)
                res.put(name, val);
        }

        int srcModes = count(res, "src-client-node-config", "src-thin", "src-thin-config");

        if (srcModes != 1) {
            throw new IllegalArgumentException("Specify exactly one of '--src-client-node-config', '--src-thin' or " +
                "'--src-thin-config'.");
        }

        int destModes = count(res, "dest-client-node-config", "dest-thin", "dest-thin-config", "destination");

        if (destModes != 1) {
            throw new IllegalArgumentException("Specify exactly one of '--dest-client-node-config', '--dest-thin', " +
                "'--dest-thin-config' and '--destination'.");
        }

        if (res.containsKey("cache-config-transformer-parameters") && !res.containsKey("cache-config-transformer"))
            throw new IllegalArgumentException("Transformer parameters require '--cache-config-transformer'.");

        configuration(res).validate();

        return res;
    }

    /** */
    static IgniteToIgniteMigrationConfiguration configuration(Map<String, String> options) {
        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.setNoBinaryMetadataCreate(options.containsKey("no-binary-metadata-create"));
        mCfg.setNoMappingsCreate(options.containsKey("no-mappings-create"));

        CacheMigrationConfiguration cmCfg = mCfg.getCache();

        cmCfg.setCreateCacheIfNotExists(options.containsKey("create-cache-if-not-exists"));
        cmCfg.setNoCacheCreate(options.containsKey("no-cache-create"));
        cmCfg.setSkipEnrichment(options.containsKey("skip-cache-config-enrichment"));

        mCfg.setMoveDataStructures(bool(options, "move-data-structures", true));
        mCfg.setOverwriteDataStructures(options.containsKey("overwrite-data-structures"));

        CacheDataMigrationConfiguration dataCfg = mCfg.getCacheData();

        dataCfg.setSkipExpireTime(options.containsKey("skip-expire-time"));
        dataCfg.setSkipConflictVersion(options.containsKey("skip-cdc-info"));
        dataCfg.setBatchSize(integer(options, "batch-size", CacheDataMigrationConfiguration.DFLT_BATCH_SIZE));
        dataCfg.setReadLimitInSec(integer(options, "read-limit-in-sec", 0));
        dataCfg.setWriteLimitInSec(integer(options, "write-limit-in-sec", 0));
        dataCfg.setQueueCapacity(integer(options, "queue-capacity", CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY));

        if (options.containsKey("read-threads"))
            dataCfg.setReadThreads(integer(options, "read-threads", 0));

        if (options.containsKey("write-threads"))
            dataCfg.setWriteThreads(integer(options, "write-threads", 0));

        if (options.containsKey("cache-group-names"))
            mCfg.getCache().setCacheGroupNames(Arrays.asList(options.get("cache-group-names").split(",", -1)));

        configureDataStreamer(options, mCfg, options.containsKey("config"));

        return mCfg;
    }

    /** */
    private static void configureDataStreamer(Map<String, String> options, IgniteToIgniteMigrationConfiguration cfg, boolean deferXml) {
        if (options.containsKey("use-data-streamer"))
            cfg.getCacheData().setUseDataStreamer(true);

        boolean hasSettings = STREAMER_OPTIONS.stream().anyMatch(options::containsKey);

        if (!cfg.getCacheData().useDataStreamer() && hasSettings && !deferXml)
            throw new IllegalArgumentException("DataStreamer settings require '--use-data-streamer' or XML configuration.");

        if (cfg.getCacheData().useDataStreamer() && !options.containsKey("dest-client-node-config"))
            throw new IllegalArgumentException("DataStreamer requires '--dest-client-node-config'.");

        Map<String, Integer> values = new HashMap<>();

        for (String name : STREAMER_OPTIONS) {
            if (!"allow-overwrite".equals(name) && options.containsKey(name)) {
                int val = integer(options, name, 0);
                int min = "timeout".equals(name) ? -1 : "auto-flush-frequency".equals(name) ? 0 : 1;

                if (val < min)
                    throw new IllegalArgumentException("Invalid DataStreamer setting: " + option(name) + '.');

                values.put(name, val);
            }
        }

        if (!hasSettings)
            return;

        Consumer<IgniteDataStreamer<Object, Object>> xmlCfg = cfg.getCacheData().dataStreamerConfiguration();

        cfg.getCacheData().setDataStreamerConfiguration(streamer -> {
            xmlCfg.accept(streamer);

            if (options.containsKey("allow-overwrite"))
                streamer.allowOverwrite(true);

            if (values.containsKey("per-node-buffer-size"))
                streamer.perNodeBufferSize(values.get("per-node-buffer-size"));

            if (values.containsKey("per-node-parallel-operations"))
                streamer.perNodeParallelOperations(values.get("per-node-parallel-operations"));

            if (values.containsKey("per-thread-buffer-size"))
                streamer.perThreadBufferSize(values.get("per-thread-buffer-size"));

            if (values.containsKey("timeout"))
                streamer.timeout(values.get("timeout"));

            if (values.containsKey("auto-flush-frequency"))
                streamer.autoFlushFrequency(values.get("auto-flush-frequency"));
        });
    }

    /** */
    private static int integer(Map<String, String> options, String name, int dfltVal) {
        try {
            return options.containsKey(name) ? Integer.parseInt(options.get(name)) : dfltVal;
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException("Expected an integer for " + option(name) + '.', e);
        }
    }

    /** */
    private static boolean bool(Map<String, String> options, String name, boolean dflt) {
        String val = options.get(name);

        if (val == null)
            return dflt;

        if (!"true".equalsIgnoreCase(val) && !"false".equalsIgnoreCase(val))
            throw new IllegalArgumentException("Expected true or false for " + option(name) + '.');

        return Boolean.parseBoolean(val);
    }

    /** Counts selected options. */
    private static int count(Map<String, String> options, String... names) {
        int cnt = 0;

        for (String name : names) {
            if (options.containsKey(name))
                cnt++;
        }

        return cnt;
    }

    /** Formats an option name for an error message. */
    private static String option(String name) {
        return "'--" + name + "'";
    }

    /** Loads a connection XML context, or returns {@code null} for direct-address/custom endpoints. */
    private static @Nullable GenericApplicationContext connectionContext(Map<String, String> options, String prefix) throws Exception {
        String path = options.get(prefix + "-client-node-config");

        if (path == null)
            path = options.get(prefix + "-thin-config");

        return path == null ? null : context(path);
    }

    /** Creates a thin-client connection configuration from addresses or a Spring XML bean. */
    static ClientConfiguration thinConfiguration(Map<String, String> options, String prefix, GenericApplicationContext ctx) {
        String addrsStr = options.get(prefix + "-thin");

        if (addrsStr != null) {
            String[] addrs = Arrays.stream(addrsStr.split(",", -1)).map(String::trim).toArray(String[]::new);

            if (Arrays.stream(addrs).anyMatch(String::isEmpty))
                throw new IllegalArgumentException("Thin-client addresses must be non-empty and comma-separated.");

            return new ClientConfiguration().setAddresses(addrs);
        }

        return bean(ctx, ClientConfiguration.class, prefix + " thin-client configuration");
    }

    /** */
    static GenericApplicationContext context(String path) throws Exception {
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
        Map<String, String> options,
        IgniteToIgniteMigrationConfiguration cfg,
        IgniteConfiguration destCfg
    ) throws Exception {
        if (!options.containsKey("cache-config-transformer"))
            return;

        Object transformer = Class.forName(options.get("cache-config-transformer")).getDeclaredConstructor().newInstance();

        Map<String, String> params = new HashMap<>();

        if (options.containsKey("cache-config-transformer-parameters")) {
            for (String param : options.get("cache-config-transformer-parameters").split(",", -1)) {
                String[] pair = param.split("=", 2);

                if (pair.length != 2 || pair[0].isEmpty() || params.putIfAbsent(pair[0], pair[1]) != null)
                    throw new IllegalArgumentException("Invalid or duplicate transformer parameter: " + param + '.');
            }
        }

        if (!params.isEmpty()) {
            try {
                transformer.getClass().getMethod("configure", Map.class).invoke(transformer, params);
            }
            catch (NoSuchMethodException e) {
                throw new IllegalArgumentException("Transformer parameters require a public configure(Map) method: " +
                    transformer.getClass().getName() + '.');
            }
            catch (ReflectiveOperationException e) {
                throw new IllegalArgumentException("Failed to configure cache transformer: " +
                    transformer.getClass().getName() + '.', e);
            }
        }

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

    /**
     * Overlays CLI-specified values onto an XML-loaded configuration. Only flags explicitly present in the command line
     * override XML values.
     */
    static void merge(
        IgniteToIgniteMigrationConfiguration target,
        IgniteToIgniteMigrationConfiguration xml, Map<String, String> options
    ) {
        if (!options.containsKey("no-binary-metadata-create"))
            target.setNoBinaryMetadataCreate(xml.noBinaryMetadataCreate());

        if (!options.containsKey("no-mappings-create"))
            target.setNoMappingsCreate(xml.noMappingsCreate());

        CacheMigrationConfiguration dstSel = target.getCache();
        CacheMigrationConfiguration srcSel = xml.getCache();

        if (!options.containsKey("no-cache-create"))
            dstSel.setNoCacheCreate(srcSel.noCacheCreate());

        if (!options.containsKey("skip-cache-config-enrichment"))
            dstSel.setSkipEnrichment(srcSel.skipEnrichment());

        if (!options.containsKey("create-cache-if-not-exists"))
            dstSel.setCreateCacheIfNotExists(srcSel.createCacheIfNotExists());

        if (!options.containsKey("move-data-structures"))
            target.setMoveDataStructures(xml.moveDataStructures());

        if (!options.containsKey("overwrite-data-structures"))
            target.setOverwriteDataStructures(xml.overwriteDataStructures());

        if (!options.containsKey("cache-group-names"))
            dstSel.setCacheGroupNames(new ArrayList<>(srcSel.cacheGroupNames()));

        if (!options.containsKey("cache-config-transformer"))
            dstSel.setCacheConfigurationTransformer(srcSel.cacheConfigurationTransformer());

        MetastorageMigrationConfiguration dstMeta = target.getMetastorage();
        MetastorageMigrationConfiguration srcMeta = xml.getMetastorage();

        dstMeta.setFilters(new ArrayList<>(srcMeta.filters()));
        dstMeta.setIncludedKeys(new ArrayList<>(srcMeta.includedKeys()));
        dstMeta.setIncludedPrefixes(new ArrayList<>(srcMeta.includedPrefixes()));

        CacheDataMigrationConfiguration dstData = target.getCacheData();
        CacheDataMigrationConfiguration srcData = xml.getCacheData();

        if (!options.containsKey("skip-expire-time"))
            dstData.setSkipExpireTime(srcData.skipExpireTime());

        if (!options.containsKey("skip-cdc-info"))
            dstData.setSkipConflictVersion(srcData.skipConflictVersion());

        if (!options.containsKey("batch-size"))
            dstData.setBatchSize(srcData.batchSize());

        if (!options.containsKey("read-threads"))
            dstData.setReadThreads(srcData.readThreads());

        if (!options.containsKey("write-threads"))
            dstData.setWriteThreads(srcData.writeThreads());

        if (!options.containsKey("read-limit-in-sec"))
            dstData.setReadLimitInSec(srcData.readLimitInSec());

        if (!options.containsKey("write-limit-in-sec"))
            dstData.setWriteLimitInSec(srcData.writeLimitInSec());

        if (!options.containsKey("queue-capacity"))
            dstData.setQueueCapacity(srcData.queueCapacity());

        if (!options.containsKey("use-data-streamer"))
            dstData.setUseDataStreamer(srcData.useDataStreamer());

        dstData.setDataStreamerConfiguration(srcData.dataStreamerConfiguration());

        configureDataStreamer(options, target, false);
    }

    /** */
    private static void usage() {
        X.println("Usage: ignite-to-ignite.sh <one source connection option> <one destination connection option>",
            "--src-client-node-config source.xml | --src-thin host:port,... | --src-thin-config thin.xml",
            "--dest-client-node-config destination.xml | --dest-thin host:port,... | --dest-thin-config thin.xml",
            "Connection XML contains one IgniteConfiguration (thick) or ClientConfiguration (thin) bean.",
            "Options: --config migration.xml (Spring XML with IgniteToIgniteMigrationConfiguration bean)",
            "         --cache-group-names group1,group2 --batch-size N --read-threads N --write-threads N",
            "         --read-limit-in-sec N --write-limit-in-sec N --queue-capacity N",
            "         --no-cache-create | --create-cache-if-not-exists",
            "         --skip-cache-config-enrichment",
            "         --no-binary-metadata-create --no-mappings-create --skip-expire-time",
            "         --skip-cdc-info",
            "         --move-data-structures true|false",
            "         --overwrite-data-structures",
            "         --use-data-streamer [--allow-overwrite] [--per-node-buffer-size N]",
            "         --per-node-parallel-operations N --per-thread-buffer-size N --timeout N --auto-flush-frequency N",
            "         --cache-config-transformer FQN [--cache-config-transformer-parameters key=value,...]",
            "         --destination FQN (custom IgniteMigrationConsumer instead of a built-in destination)",
            "         --help");
    }
}
