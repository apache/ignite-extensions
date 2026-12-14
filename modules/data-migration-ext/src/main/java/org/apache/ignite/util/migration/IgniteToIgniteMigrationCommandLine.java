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
import org.apache.ignite.internal.management.api.CommandUtils;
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
import static org.apache.ignite.internal.management.api.CommandUtils.toFormattedFieldName;
import static org.apache.ignite.startup.cmdline.CommandLineStartup.isHelp;

/** Command-line application entry point. */
public class IgniteToIgniteMigrationCommandLine {
    /** Whether startup banner output is suppressed. */
    private static final boolean QUIET = IgniteSystemProperties.getBoolean(IgniteSystemProperties.IGNITE_QUIET);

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
            MigrationCommandArguments options = parse(args);

            IgniteToIgniteMigrationConfiguration cfg = configuration(options);

            if (options.config() != null) {
                GenericApplicationContext cfgCtx = context(options.config());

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

            if (cfg.getCacheData().useDataStreamer() && options.destClientNodeConfig() == null)
                throw new IllegalArgumentException("DataStreamer requires '--dest-client-node-config'.");

            try (GenericApplicationContext srcCtx = connectionContext(options, "src");
                 GenericApplicationContext destCtx = connectionContext(options, "dest")) {

                IgniteConfiguration srcCfg = options.srcClientNodeConfig() != null
                    ? nodeConfiguration(srcCtx, "source")
                    : null;

                IgniteConfiguration destCfg = options.destClientNodeConfig() != null
                    ? nodeConfiguration(destCtx, "destination")
                    : null;

                ClientConfiguration srcClientCfg = srcCfg == null
                    ? thinConfiguration(options, "src", srcCtx)
                    : null;

                ClientConfiguration destClientCfg = destCfg == null && options.destination() == null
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
                else if (options.destination() != null)
                    dest = (IgniteMigrationConsumer<?>)Class.forName(options.destination())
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
    static MigrationCommandArguments parse(String... args) {
        List<CLIArgument<?>> descriptors = new ArrayList<>();

        Consumer<java.lang.reflect.Field> addArg = fld -> {
            String name = toFormattedFieldName(fld).toLowerCase(java.util.Locale.ROOT);

            if (fld.getType() == Boolean.class)
                descriptors.add(optionalArgument(name, Boolean.class).withDefault((Boolean)null).build());
            else if (fld.getType() == Integer.class)
                descriptors.add(optionalArgument(name, Integer.class).build());
            else {
                descriptors.add(optionalArgument(name, String.class).withValidator((arg, val) -> {
                    if (val.isEmpty())
                        throw new IllegalArgumentException("Missing value for '" + arg + "'.");
                }).build());
            }
        };

        CommandUtils.visitCommandParams(MigrationCommandArguments.class, addArg, addArg,
            (grp, fields) -> fields.forEach(addArg));

        CLIArgumentParser parser = new CLIArgumentParser(Collections.emptyList(), descriptors, null);

        parser.parse(Arrays.asList(args).listIterator());

        MigrationCommandArguments res = CommandUtils.argument(MigrationCommandArguments.class, (fld, pos) -> parser.get(pos),
            fld -> parser.get(toFormattedFieldName(fld).toLowerCase(java.util.Locale.ROOT)));

        if (res.cacheConfigTransformerParameters() != null && res.cacheConfigTransformer() == null)
            throw new IllegalArgumentException("Transformer parameters require '--cache-config-transformer'.");

        configuration(res).validate();

        return res;
    }

    /** */
    static IgniteToIgniteMigrationConfiguration configuration(MigrationCommandArguments options) {
        IgniteToIgniteMigrationConfiguration mCfg = new IgniteToIgniteMigrationConfiguration();

        mCfg.setNoBinaryMetadataCreate(Boolean.TRUE.equals(options.noBinaryMetadataCreate()));
        mCfg.setNoMappingsCreate(Boolean.TRUE.equals(options.noMappingsCreate()));

        CacheMigrationConfiguration cmCfg = mCfg.getCache();

        cmCfg.setCreateCacheIfNotExists(Boolean.TRUE.equals(options.createCacheIfNotExists()));
        cmCfg.setNoCacheCreate(Boolean.TRUE.equals(options.noCacheCreate()));
        cmCfg.setSkipEnrichment(Boolean.TRUE.equals(options.skipCacheConfigEnrichment()));

        mCfg.setMoveDataStructures(bool(options.moveDataStructures(), "move-data-structures", true));
        mCfg.setOverwriteDataStructures(Boolean.TRUE.equals(options.overwriteDataStructures()));

        CacheDataMigrationConfiguration dataCfg = mCfg.getCacheData();

        dataCfg.setSkipExpireTime(Boolean.TRUE.equals(options.skipExpireTime()));
        dataCfg.setSkipConflictVersion(Boolean.TRUE.equals(options.skipCdcInfo()));
        dataCfg.setBatchSize(defaultInt(options.batchSize(), CacheDataMigrationConfiguration.DFLT_BATCH_SIZE));
        dataCfg.setReadLimitInSec(defaultInt(options.readLimitInSec(), 0));
        dataCfg.setWriteLimitInSec(defaultInt(options.writeLimitInSec(), 0));
        dataCfg.setQueueCapacity(defaultInt(options.queueCapacity(), CacheDataMigrationConfiguration.DFLT_QUEUE_CAPACITY));

        if (options.readThreads() != null)
            dataCfg.setReadThreads(options.readThreads());

        if (options.writeThreads() != null)
            dataCfg.setWriteThreads(options.writeThreads());

        if (options.cacheGroupNames() != null)
            mCfg.getCache().setCacheGroupNames(Arrays.asList(options.cacheGroupNames().split(",", -1)));

        configureDataStreamer(options, mCfg, options.config() != null);

        return mCfg;
    }

    /** */
    private static void configureDataStreamer(
        MigrationCommandArguments options,
        IgniteToIgniteMigrationConfiguration cfg,
        boolean deferXml
    ) {
        if (Boolean.TRUE.equals(options.useDataStreamer()))
            cfg.getCacheData().setUseDataStreamer(true);

        boolean hasSettings = options.allowOverwrite() != null || options.perNodeBufferSize() != null ||
            options.perNodeParallelOperations() != null || options.perThreadBufferSize() != null || options.timeout() != null ||
            options.autoFlushFrequency() != null;

        if (!cfg.getCacheData().useDataStreamer() && hasSettings && !deferXml)
            throw new IllegalArgumentException("DataStreamer settings require '--use-data-streamer' or XML configuration.");

        if (cfg.getCacheData().useDataStreamer() && options.destClientNodeConfig() == null)
            throw new IllegalArgumentException("DataStreamer requires '--dest-client-node-config'.");

        Integer nodeBuf = streamerValue(options.perNodeBufferSize(), "per-node-buffer-size", 1);
        Integer parallelOps = streamerValue(options.perNodeParallelOperations(), "per-node-parallel-operations", 1);
        Integer threadBuf = streamerValue(options.perThreadBufferSize(), "per-thread-buffer-size", 1);
        Integer timeout = streamerValue(options.timeout(), "timeout", -1);
        Integer flush = streamerValue(options.autoFlushFrequency(), "auto-flush-frequency", 0);

        if (!hasSettings)
            return;

        Consumer<IgniteDataStreamer<Object, Object>> xmlCfg = cfg.getCacheData().dataStreamerConfiguration();

        cfg.getCacheData().setDataStreamerConfiguration(streamer -> {
            xmlCfg.accept(streamer);

            if (Boolean.TRUE.equals(options.allowOverwrite()))
                streamer.allowOverwrite(true);

            if (nodeBuf != null)
                streamer.perNodeBufferSize(nodeBuf);

            if (parallelOps != null)
                streamer.perNodeParallelOperations(parallelOps);

            if (threadBuf != null)
                streamer.perThreadBufferSize(threadBuf);

            if (timeout != null)
                streamer.timeout(timeout);

            if (flush != null)
                streamer.autoFlushFrequency(flush);
        });
    }

    /** */
    private static Integer streamerValue(Integer val, String name, int min) {
        if (val == null)
            return null;

        if (val < min)
            throw new IllegalArgumentException("Invalid DataStreamer setting: " + option(name) + '.');

        return val;
    }

    /** */
    private static int defaultInt(Integer val, int dfltVal) {
        return val == null ? dfltVal : val;
    }

    /** */
    private static boolean bool(String val, String name, boolean dflt) {
        if (val == null)
            return dflt;

        if (!"true".equalsIgnoreCase(val) && !"false".equalsIgnoreCase(val))
            throw new IllegalArgumentException("Expected true or false for " + option(name) + '.');

        return Boolean.parseBoolean(val);
    }

    /** Formats an option name for an error message. */
    private static String option(String name) {
        return "'--" + name + "'";
    }

    /** Loads a connection XML context, or returns {@code null} for direct-address/custom endpoints. */
    private static @Nullable GenericApplicationContext connectionContext(MigrationCommandArguments options, String prefix)
        throws Exception {
        String path = "src".equals(prefix) ? options.srcClientNodeConfig() : options.destClientNodeConfig();

        if (path == null)
            path = "src".equals(prefix) ? options.srcThinConfig() : options.destThinConfig();

        return path == null ? null : context(path);
    }

    /** Creates a thin-client connection configuration from addresses or a Spring XML bean. */
    static ClientConfiguration thinConfiguration(MigrationCommandArguments options, String prefix, GenericApplicationContext ctx) {
        String addrsStr = "src".equals(prefix) ? options.srcThin() : options.destThin();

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
        MigrationCommandArguments options,
        IgniteToIgniteMigrationConfiguration cfg,
        IgniteConfiguration destCfg
    ) throws Exception {
        if (options.cacheConfigTransformer() == null)
            return;

        Object transformer = Class.forName(options.cacheConfigTransformer()).getDeclaredConstructor().newInstance();

        Map<String, String> params = new HashMap<>();

        if (options.cacheConfigTransformerParameters() != null) {
            for (String param : options.cacheConfigTransformerParameters().split(",", -1)) {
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
        IgniteToIgniteMigrationConfiguration xml, MigrationCommandArguments options
    ) {
        if (options.noBinaryMetadataCreate() == null)
            target.setNoBinaryMetadataCreate(xml.noBinaryMetadataCreate());

        if (options.noMappingsCreate() == null)
            target.setNoMappingsCreate(xml.noMappingsCreate());

        CacheMigrationConfiguration dstSel = target.getCache();
        CacheMigrationConfiguration srcSel = xml.getCache();

        if (options.noCacheCreate() == null)
            dstSel.setNoCacheCreate(srcSel.noCacheCreate());

        if (options.skipCacheConfigEnrichment() == null)
            dstSel.setSkipEnrichment(srcSel.skipEnrichment());

        if (options.createCacheIfNotExists() == null)
            dstSel.setCreateCacheIfNotExists(srcSel.createCacheIfNotExists());

        if (options.moveDataStructures() == null)
            target.setMoveDataStructures(xml.moveDataStructures());

        if (options.overwriteDataStructures() == null)
            target.setOverwriteDataStructures(xml.overwriteDataStructures());

        if (options.cacheGroupNames() == null)
            dstSel.setCacheGroupNames(new ArrayList<>(srcSel.cacheGroupNames()));

        if (options.cacheConfigTransformer() == null)
            dstSel.setCacheConfigurationTransformer(srcSel.cacheConfigurationTransformer());

        MetastorageMigrationConfiguration dstMeta = target.getMetastorage();
        MetastorageMigrationConfiguration srcMeta = xml.getMetastorage();

        dstMeta.setFilters(new ArrayList<>(srcMeta.filters()));
        dstMeta.setIncludedKeys(new ArrayList<>(srcMeta.includedKeys()));
        dstMeta.setIncludedPrefixes(new ArrayList<>(srcMeta.includedPrefixes()));

        CacheDataMigrationConfiguration dstData = target.getCacheData();
        CacheDataMigrationConfiguration srcData = xml.getCacheData();

        if (options.skipExpireTime() == null)
            dstData.setSkipExpireTime(srcData.skipExpireTime());

        if (options.skipCdcInfo() == null)
            dstData.setSkipConflictVersion(srcData.skipConflictVersion());

        if (options.batchSize() == null)
            dstData.setBatchSize(srcData.batchSize());

        if (options.readThreads() == null)
            dstData.setReadThreads(srcData.readThreads());

        if (options.writeThreads() == null)
            dstData.setWriteThreads(srcData.writeThreads());

        if (options.readLimitInSec() == null)
            dstData.setReadLimitInSec(srcData.readLimitInSec());

        if (options.writeLimitInSec() == null)
            dstData.setWriteLimitInSec(srcData.writeLimitInSec());

        if (options.queueCapacity() == null)
            dstData.setQueueCapacity(srcData.queueCapacity());

        if (options.useDataStreamer() == null)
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
