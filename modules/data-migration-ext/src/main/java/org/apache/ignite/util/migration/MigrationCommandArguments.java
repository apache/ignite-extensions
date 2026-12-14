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

import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.ArgumentGroup;

/** Arguments for the migration command. */
@ArgumentGroup(value = {"srcClientNodeConfig", "srcThin", "srcThinConfig"}, optional = false, onlyOneOf = true)
@ArgumentGroup(value = {"destClientNodeConfig", "destThin", "destThinConfig", "destination"}, optional = false, onlyOneOf = true)
public class MigrationCommandArguments extends IgniteDataTransferObject {
    /** */
    private static final long serialVersionUID = 0L;

    /** */
    @Argument(optional = true)
    private String srcClientNodeConfig;

    /** */
    @Argument(optional = true)
    private String srcThin;

    /** */
    @Argument(optional = true)
    private String srcThinConfig;

    /** */
    @Argument(optional = true)
    private String destClientNodeConfig;

    /** */
    @Argument(optional = true)
    private String destThin;

    /** */
    @Argument(optional = true)
    private String destThinConfig;

    /** */
    @Argument(optional = true)
    private String destination;

    /** Migration configuration. */
    @Argument(optional = true) private String config;

    /** Cache groups. */
    @Argument(optional = true) private String cacheGroupNames;

    /** Batch size. */
    @Argument(optional = true) private Integer batchSize;

    /** Reader count. */
    @Argument(optional = true) private Integer readThreads;

    /** Writer count. */
    @Argument(optional = true) private Integer writeThreads;

    /** Read rate. */
    @Argument(optional = true) private Integer readLimitInSec;

    /** Write rate. */
    @Argument(optional = true) private Integer writeLimitInSec;

    /** Queue capacity. */
    @Argument(optional = true) private Integer queueCapacity;

    /** Transformer class. */
    @Argument(optional = true) private String cacheConfigTransformer;

    /** Transformer parameters. */
    @Argument(optional = true) private String cacheConfigTransformerParameters;

    /** Whether data structures are migrated. */
    @Argument(optional = true) private String moveDataStructures;

    /** Streamer node buffer size. */
    @Argument(optional = true) private Integer perNodeBufferSize;

    /** Streamer parallel operations. */
    @Argument(optional = true) private Integer perNodeParallelOperations;

    /** Streamer thread buffer size. */
    @Argument(optional = true) private Integer perThreadBufferSize;

    /** Streamer timeout. */
    @Argument(optional = true) private Integer timeout;

    /** Streamer flush frequency. */
    @Argument(optional = true) private Integer autoFlushFrequency;

    /** Cache creation switch. */
    @Argument(optional = true) private Boolean noCacheCreate;

    /** Existing cache switch. */
    @Argument(optional = true) private Boolean createCacheIfNotExists;

    /** Binary metadata switch. */
    @Argument(optional = true) private Boolean noBinaryMetadataCreate;

    /** Mappings switch. */
    @Argument(optional = true) private Boolean noMappingsCreate;

    /** Expiry switch. */
    @Argument(optional = true) private Boolean skipExpireTime;

    /** Conflict version switch. */
    @Argument(optional = true) private Boolean skipCdcInfo;

    /** Streamer switch. */
    @Argument(optional = true) private Boolean useDataStreamer;

    /** Streamer overwrite switch. */
    @Argument(optional = true) private Boolean allowOverwrite;

    /** Structure overwrite switch. */
    @Argument(optional = true) private Boolean overwriteDataStructures;

    /** Cache configuration enrichment switch. */
    @Argument(optional = true) private Boolean skipCacheConfigEnrichment;

    /** @return Source client node configuration path. */
    public String srcClientNodeConfig() {
        return srcClientNodeConfig;
    }

    /** @param val Source client node configuration path. */
    public void srcClientNodeConfig(String val) {
        srcClientNodeConfig = val;
    }

    /** @return Source thin client addresses. */
    public String srcThin() {
        return srcThin;
    }

    /** @param val Source thin client addresses. */
    public void srcThin(String val) {
        srcThin = val;
    }

    /** @return Source thin client configuration path. */
    public String srcThinConfig() {
        return srcThinConfig;
    }

    /** @param val Source thin client configuration path. */
    public void srcThinConfig(String val) {
        srcThinConfig = val;
    }

    /** @return Destination client node configuration path. */
    public String destClientNodeConfig() {
        return destClientNodeConfig;
    }

    /** @param val Destination client node configuration path. */
    public void destClientNodeConfig(String val) {
        destClientNodeConfig = val;
    }

    /** @return Destination thin client addresses. */
    public String destThin() {
        return destThin;
    }

    /** @param val Destination thin client addresses. */
    public void destThin(String val) {
        destThin = val;
    }

    /** @return Destination thin client configuration path. */
    public String destThinConfig() {
        return destThinConfig;
    }

    /** @param val Destination thin client configuration path. */
    public void destThinConfig(String val) {
        destThinConfig = val;
    }

    /** @return Custom destination class name. */
    public String destination() {
        return destination;
    }

    /** @param val Custom destination class name. */
    public void destination(String val) {
        destination = val;
    }

    /** @return Configuration path. */
    public String config() {
        return config;
    }

    /** @param val Configuration path. */
    public void config(String val) {
        config = val;
    }

    /** @return Cache groups. */
    public String cacheGroupNames() {
        return cacheGroupNames;
    }

    /** @param val Cache groups. */
    public void cacheGroupNames(String val) {
        cacheGroupNames = val;
    }

    /** @return Batch size. */
    public Integer batchSize() {
        return batchSize;
    }

    /** @param val Batch size. */
    public void batchSize(Integer val) {
        batchSize = val;
    }

    /** @return Reader count. */
    public Integer readThreads() {
        return readThreads;
    }

    /** @param val Reader count. */
    public void readThreads(Integer val) {
        readThreads = val;
    }

    /** @return Writer count. */
    public Integer writeThreads() {
        return writeThreads;
    }

    /** @param val Writer count. */
    public void writeThreads(Integer val) {
        writeThreads = val;
    }

    /** @return Read rate. */
    public Integer readLimitInSec() {
        return readLimitInSec;
    }

    /** @param val Read rate. */
    public void readLimitInSec(Integer val) {
        readLimitInSec = val;
    }

    /** @return Write rate. */
    public Integer writeLimitInSec() {
        return writeLimitInSec;
    }

    /** @param val Write rate. */
    public void writeLimitInSec(Integer val) {
        writeLimitInSec = val;
    }

    /** @return Queue capacity. */
    public Integer queueCapacity() {
        return queueCapacity;
    }

    /** @param val Queue capacity. */
    public void queueCapacity(Integer val) {
        queueCapacity = val;
    }

    /** @return Transformer class. */
    public String cacheConfigTransformer() {
        return cacheConfigTransformer;
    }

    /** @param val Transformer class. */
    public void cacheConfigTransformer(String val) {
        cacheConfigTransformer = val;
    }

    /** @return Transformer parameters. */
    public String cacheConfigTransformerParameters() {
        return cacheConfigTransformerParameters;
    }

    /** @param val Transformer parameters. */
    public void cacheConfigTransformerParameters(String val) {
        cacheConfigTransformerParameters = val;
    }

    /** @return Data structure switch. */
    public String moveDataStructures() {
        return moveDataStructures;
    }

    /** @param val Data structure switch. */
    public void moveDataStructures(String val) {
        moveDataStructures = val;
    }

    /** @return Node buffer size. */
    public Integer perNodeBufferSize() {
        return perNodeBufferSize;
    }

    /** @param val Node buffer size. */
    public void perNodeBufferSize(Integer val) {
        perNodeBufferSize = val;
    }

    /** @return Parallel operation count. */
    public Integer perNodeParallelOperations() {
        return perNodeParallelOperations;
    }

    /** @param val Parallel operation count. */
    public void perNodeParallelOperations(Integer val) {
        perNodeParallelOperations = val;
    }

    /** @return Thread buffer size. */
    public Integer perThreadBufferSize() {
        return perThreadBufferSize;
    }

    /** @param val Thread buffer size. */
    public void perThreadBufferSize(Integer val) {
        perThreadBufferSize = val;
    }

    /** @return Streamer timeout. */
    public Integer timeout() {
        return timeout;
    }

    /** @param val Streamer timeout. */
    public void timeout(Integer val) {
        timeout = val;
    }

    /** @return Flush frequency. */
    public Integer autoFlushFrequency() {
        return autoFlushFrequency;
    }

    /** @param val Flush frequency. */
    public void autoFlushFrequency(Integer val) {
        autoFlushFrequency = val;
    }

    /** @return Cache creation switch. */
    public Boolean noCacheCreate() {
        return noCacheCreate;
    }

    /** @param val Cache creation switch. */
    public void noCacheCreate(Boolean val) {
        noCacheCreate = val;
    }

    /** @return Existing cache switch. */
    public Boolean createCacheIfNotExists() {
        return createCacheIfNotExists;
    }

    /** @param val Existing cache switch. */
    public void createCacheIfNotExists(Boolean val) {
        createCacheIfNotExists = val;
    }

    /** @return Metadata switch. */
    public Boolean noBinaryMetadataCreate() {
        return noBinaryMetadataCreate;
    }

    /** @param val Metadata switch. */
    public void noBinaryMetadataCreate(Boolean val) {
        noBinaryMetadataCreate = val;
    }

    /** @return Mappings switch. */
    public Boolean noMappingsCreate() {
        return noMappingsCreate;
    }

    /** @param val Mappings switch. */
    public void noMappingsCreate(Boolean val) {
        noMappingsCreate = val;
    }

    /** @return Expiry switch. */
    public Boolean skipExpireTime() {
        return skipExpireTime;
    }

    /** @param val Expiry switch. */
    public void skipExpireTime(Boolean val) {
        skipExpireTime = val;
    }

    /** @return Conflict version switch. */
    public Boolean skipCdcInfo() {
        return skipCdcInfo;
    }

    /** @param val Conflict version switch. */
    public void skipCdcInfo(Boolean val) {
        skipCdcInfo = val;
    }

    /** @return Streamer switch. */
    public Boolean useDataStreamer() {
        return useDataStreamer;
    }

    /** @param val Streamer switch. */
    public void useDataStreamer(Boolean val) {
        useDataStreamer = val;
    }

    /** @return Overwrite switch. */
    public Boolean allowOverwrite() {
        return allowOverwrite;
    }

    /** @param val Overwrite switch. */
    public void allowOverwrite(Boolean val) {
        allowOverwrite = val;
    }

    /** @return Structure overwrite switch. */
    public Boolean overwriteDataStructures() {
        return overwriteDataStructures;
    }

    /** @param val Structure overwrite switch. */
    public void overwriteDataStructures(Boolean val) {
        overwriteDataStructures = val;
    }

    /** @return Enrichment switch. */
    public Boolean skipCacheConfigEnrichment() {
        return skipCacheConfigEnrichment;
    }

    /** @param val Enrichment switch. */
    public void skipCacheConfigEnrichment(Boolean val) {
        skipCacheConfigEnrichment = val;
    }
}
