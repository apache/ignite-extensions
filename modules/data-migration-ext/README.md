<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Ignite data migration

A one-shot cluster-to-cluster migration utility. It connects to two independent
Ignite clusters using thick or thin clients. Source and destination server counts,
consistent IDs, persistence settings and affinity configurations may differ.
Data is read directly from the source and written to the destination.

Thin-client endpoints support a subset of cache configuration and metadata. A thin
source cannot enumerate all binary metadata and mappings or expose entry versions and
expiration timestamps through its scans. See [thin-client limitations](#thin-client-limitations)
for details, including behavior with a thick source and a thin destination.

## Build and install

From the extensions repository root:

```shell
mvn -B -ntp -f modules/data-migration-ext/pom.xml package -Pcheckstyle
```

Use a matching Ignite 2.20.0-SNAPSHOT installation. Copy the module JAR and its
runtime dependencies from `target/libs` to an installation library directory,
for example `$IGNITE_HOME/libs/data-migration-ext`. Copy `bin/ignite-to-ignite.sh`
to `$IGNITE_HOME/bin` and the example XML files to `$IGNITE_HOME/config/migration`.
The `extension-release` Maven profile also builds a binary ZIP with this layout.

The launcher delegates to Ignite's `control.sh`, reusing its classpath and Java
module options. Set JVM settings through `CONTROL_JVM_OPTS` and additional custom
classes through `USER_LIBS`. Logging is initialized through Ignite's logger setup
and the source configuration's `gridLogger`.

For a thick source, install this extension JAR on source servers or enable peer class loading on
the servers and source client. The scan transformer accesses Ignite internals,
so it must run with the corresponding permissions when security is enabled.
The `peerClassLoadingEnabled` settings in each XML must match its cluster.

## Run

Thick-client connection XML must contain exactly one `IgniteConfiguration` bean;
the utility starts it in client mode with a unique instance name. Thin-client
connection XML must contain exactly one `ClientConfiguration` bean. Alternatively,
pass comma-separated thin-client addresses directly. The supplied thick-client
examples use discovery ports 47500 and 47600; replace their addresses for your
environment.

```shell
bin/ignite-to-ignite.sh \
  --src-thin 127.0.0.1:10800 \
  --dest-thin-config config/migration/destination-thin.xml \
  --cache-group-names accounts,reference \
  --batch-size 256 --read-threads 4 --write-threads 4
```

Thick-to-thick mode remains available:

```shell
bin/ignite-to-ignite.sh \
  --src-client-node-config config/migration/source.xml \
  --dest-client-node-config config/migration/destination.xml \
  --skip-cdc-info \
  --batch-size 256 --read-threads 4 --write-threads 4
```

`--skip-cdc-info` is appropriate for a destination without conflict resolution.
Expiration timestamps are still copied exactly. To retain source versions,
omit this flag and configure conflict resolution for the destination caches on
both its servers and the migration client node. Ignite otherwise discards incoming
conflict versions; the utility rejects this mode when the client has no resolver.
The resolver's selection rules also apply to existing destination entries.

Source and destination must be active, distinct clusters. Read permission is
required on selected source caches and write/create permissions on the destination.
Selected distributed metadata operations also require their usual cluster permissions.
If CDC replication is enabled on the destination, configure the same `dcId` on both
clusters to avoid re-sending migrated records through an additional CDC cycle.

For a transactionally consistent copy, stop source writes externally for the
duration of migration. Scan queries do not provide snapshot isolation. Synchronize
server clocks to preserve absolute expiration timestamps. Source scans follow
the cache's configured access-expiration behavior.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--src-client-node-config path` | One source option required | Source Spring XML with `IgniteConfiguration`. |
| `--src-thin host:port,...` | One source option required | Source thin-client addresses. |
| `--src-thin-config path` | One source option required | Spring XML with `ClientConfiguration`. |
| `--dest-client-node-config path` | One destination option required | Destination Spring XML with `IgniteConfiguration`. |
| `--dest-thin host:port,...` | One destination option required | Destination thin-client addresses. |
| `--dest-thin-config path` | One destination option required | Spring XML with `ClientConfiguration`. |
| `--destination class` | None | Public no-argument `MigrationDestination`, instead of a built-in destination. |
| `--config path` | None | Spring XML with `IgniteToIgniteMigrationConfiguration`, including optional metastorage filters. |
| `--cache-group-names a,b` | All | Source groups; an ungrouped cache is selected by its cache name. |
| `--no-cache-create` | false | Do not create destination caches; selected destination caches must already exist. |
| `--create-cache-if-not-exists` | false | Accept existing destination caches and create missing ones. |
| `--no-binary-metdata-create` | false | Skip explicit binary metadata registration. |
| `--no-mappings-create` | false | Skip explicit type mapping registration. |
| `--batch-size N` | 1 | Maximum entries in a write batch. |
| `--read-threads N` | 1 | Number of cache-data reader threads in its dedicated pool. |
| `--write-threads N` | 1 | Number of cache-data writer threads in its dedicated pool. |
| `--queue-capacity N` | 64 | Maximum queued batches; a full queue blocks readers. |
| `--read-limit-in-sec N` | 0 | Global read rate in entries/second; zero is unlimited. |
| `--write-limit-in-sec N` | 0 | Global write submission rate; zero is unlimited. |
| `--skip-expire-time` | false | Ignore source expiration timestamps. |
| `--skip-cdc-info` | false | Ignore source conflict versions. |
| `--move-data-structures true\|false` | true | Include data structure backing caches. |
| `--cache-config-transformer class` | Identity | Public no-argument `Function` or `BiFunction` (destination-aware). |
| `--cache-config-transformer-parameters k=v,...` | None | Invoked reflectively via a public `configure(Map)` method on the transformer. |
| `--help` | | Print usage and exit successfully. |

Without `--no-cache-create` or `--create-cache-if-not-exists`, an existing selected destination cache is an error.
If both options are specified, `--no-cache-create` takes precedence: missing caches are not created.
The utility does not delete destination records absent from the source.

### Thin-client limitations

When either endpoint uses a thin client, the pipeline transfers selected cache
configuration and records. A thin source also transfers binary metadata known to its
local binary context and Java mappings whose classes are loadable by the migration
process. Metadata and mappings unavailable to the thin client cannot be enumerated;
non-Java mappings are not exposed. Distributed metastorage, SQL views, and data-structure
state are skipped. Cache-data transfer also registers metadata and Java mappings found
in transferred entries unless `--no-binary-metdata-create` or `--no-mappings-create`
disables it.
A thin source's ScanQuery does not return entry versions or expiry; those cannot be
preserved in thin-source migrations. Entries without these metadata are written using
ordinary cache operations and the destination cache's expiry policy; no conflict resolver
is needed for them. For a thick source and thin
destination, the cache-data transferrer reads row metadata on source primaries
and uses Ignite's internal thin-client `TcpClientCache.putAllConflict` path to retain
versions and absolute expiry. That path requires conflict resolution on the destination
servers. If source conflict versions are skipped, remaining TTL is applied per entry
through the thin client's expiry policy. `--use-data-streamer` is rejected for a thin
destination. Thin-source scans use public ScanQuery and do not expose the
primary-by-partition scheduling used by the thick-source path. Each selected cache is
scanned by one reader; multiple readers distribute the caches among themselves.

Only properties available in `ClientCacheConfiguration` can be copied to or from
a thin endpoint. The SQL-created flag is not exposed and is not preserved. A custom
cache transformer still receives a `CacheConfiguration` reconstructed from those
available properties; custom affinity functions cannot be represented by the thin
API and fall back to default rendezvous affinity. A
`BiFunction` transformer receives `null` for the destination Ignite configuration
when the destination is thin.

## DataStreamer

Add `--use-data-streamer` to use `IgniteDataStreamer`. Its settings are:

- `--allow-overwrite`
- `--per-node-buffer-size N`
- `--per-node-parallel-operations N`
- `--per-thread-buffer-size N`
- `--timeout N` (milliseconds, `-1` for unlimited)
- `--auto-flush-frequency N` (milliseconds, `0` to disable)

Unset values use Ignite defaults. Streamer settings require client-node destination
configuration and `--use-data-streamer`.

DataStreamer cannot carry entry versions or absolute expiration timestamps. A batch
with retained metadata fails before it is submitted. Use `--skip-cdc-info` and,
for expiring source data, `--skip-expire-time` to select this mode deliberately.
All streamer buffers are flushed and acknowledged before successful completion.

## Configuration and transferrers

For thick-to-thick migration, stages run in dependency order: binary metadata,
platform mappings, cache/SQL configuration, distributed settings, and cache records.
Metadata IDs, binary schemas, current QueryEntities, SQL-created flags and indexes
are retained. Binary metadata and type mappings are cluster-wide and are copied even
when only some caches are selected.

Each endpoint implements `MigrationOrigin`. Its
`connect()` method returns the raw client connection; orchestration passes that connection
to transferrer constructors. Transferrers and their entity types are grouped by category
under `org.apache.ignite.util.migration.category`:

| Package | Transferrers | Entities |
|---|---|---|
| `category.type` | `BinaryMetadataTransferrer`, `TypeMappingsTransferrer`, `ThinClientBinaryMetadataTransferrer`, `ThinClientTypeMappingsTransferrer` | Binary metadata, platform type mappings (`TypeMappingMigrationEntity`). |
| `category.metastorage` | `MetastorageTransferrer` | Distributed settings and SQL view definitions. |
| `category.cache.configuration` | `CacheConfigurationsTransferrer`, `ThinClientCacheConfigurationsTransferrer` | User-cache configurations (`CacheConfigurationMigrationEntity`). |
| `category.cache.data` | `CacheDataTransferrer`, `ThinClientCacheDataTransferrer` | User-cache records (`CacheMigrationEntry`). |
| `category.datastructures` | `DataStructuresTransferrer` | Values from existing data-structure backing caches. |

`ThickClientMigrationEndpoint` and `ThinClientMigrationEndpoint` live in
`org.apache.ignite.util.migration.endpoint` and implement `MigrationDestination`, which extends
the common `MigrationOrigin` contract. Its `connect()` returns the raw connection. Both destinations
accept individual cache-entry entities, which carry the destination cache name along with the key,
value and optional metadata. The thick destination also accepts distributed metastorage entries;
the thin destination does not. The data pipeline uses optimized batch writes for built-in endpoints,
while custom destinations can receive batches through `acceptAll`.
Different clusters are checked by cluster UUID for thick clients and overlapping server node IDs
when a thin client is involved.

`AbstractCategoryTransferrer<ORIGIN, T>` defines shared category metadata, transfer logging, and
the `transfer(destination)` operation. Category transferrers send each item directly to
`MigrationDestination.accept` on the transfer thread, without an intermediate collection or a
generic entity transformation hook. No category provider is exposed as an `Iterable`.
`IgniteToIgniteMigration` runs the transferrers in a fixed dependency order: binary metadata, type
mappings, user-cache configurations, metastorage (thick source with a thick destination only),
user-cache data, then data-structure values. The data-structure transferrer reuses
the shared cache data pipeline, while ordinary cache transferrers exclude those caches. Data-
structure backing caches must already exist on the destination; their configurations are not
transferred. Category IDs are stable; add new enum values only with IDs greater than all existing
values, and never reuse an ID.

Cache data migration owns one shared worker pool sized to the reader and writer worker counts,
each defaulting to one thread. It is closed by the transferrer after its work finishes; there is
no shared migration-wide executor.

Cache configuration and data transferrers share prepared selections of cache definitions and name
mappings. User caches and data-structure backing caches have separate selections; each is prepared
without destination writes, and its data transferrer consumes the resulting mapping. Cache selection
runs even when all destination caches already exist, because the data transferrer needs the name
mapping. Both data transferrers reuse the shared reader/writer queue, rate limits and worker cleanup.

Cache definitions are detached copies. A transformer can change backups, affinity,
data region or cache name. Returning `null` excludes the cache and its records.
The cache configuration transferrer keeps source-to-destination names separately;
the destination recalculates key partitions. Group members must still have mutually
compatible configurations.

`Function<CacheConfiguration<?, ?>, CacheConfiguration<?, ?>>` transforms a cache
configuration. A `BiFunction` also receives the destination `IgniteConfiguration`
(null for thin/custom destinations). In thin-source mode,
the source configuration contains only the properties exposed by the thin API. A public
`configure(Map<String, String>)` method receives the
`--cache-config-transformer-parameters` map. Put custom classes and their
dependencies on the utility's classpath.

Programmatic configuration uses `IgniteToIgniteMigrationConfiguration`:

```java
IgniteToIgniteMigrationConfiguration cfg = new IgniteToIgniteMigrationConfiguration();

cfg.cacheData().setSkipConflictVersion(true);
cfg.cacheData().setBatchSize(256);
cfg.cacheMigration().setCacheConfigurationTransformer(cache -> cache.setBackups(0));
cfg.metastorage().filter(new MetastorageKeyFilter(
    Arrays.asList("secret.key"), Collections.singletonList("secret.")));

IgniteToIgniteMigration.start(
    ThickClientMigrationEndpoint.create(srcCfg),
    ThickClientMigrationEndpoint.create(destCfg),
    cfg
);
```

The top-level configuration aggregates shared settings (`logger`) and per-category sub-configurations reached through
`cacheData()`, `cacheMigration()` and `metastorage()`. Each
sub-config exposes only the settings its transferrer consumes.

Cache selection and configuration changes use `cacheMigration().setCacheConfigurationTransformer(...)`.
Returning `null` skips the cache and its data. Metastorage filtering uses
`metastorage().filter(new MetastorageKeyFilter(keys, prefixes))`. Binary metadata, type mappings,
metastorage values, and cache entries are transferred directly without generic entity transformers.

```java
cfg.cacheMigration().setCacheConfigurationTransformer(cache -> {
    if ("excluded".equals(cache.getName()))
        return null;

    return cache.setBackups(0);
});
```

The cache filter runs before the cache-configuration transformer. A filtered-out cache is skipped
along with its cache data.

### Distributed metastorage

Distributed metastorage is copied only in thick-to-thick mode. The utility always excludes
the Ignite cluster identity and graceful-shutdown coordination, which belong to the source
cluster. It also skips SQL view definitions when it detects no SQL schema on the destination.

Stock Ignite authentication users, persisted encryption keys, and the actual baseline topology
are stored in local metastorage, which this utility does not copy. Distributed keys have no
plugin-specific exclusions. Other distributed records, including any application or plugin
secrets stored there, are copied unless you exclude them. Also exclude any settings you want to
keep specific to the destination, such as baseline auto-adjust or client connection policy.
Review source key names with
`SELECT NAME FROM SYS.DISTRIBUTED_METASTORAGE ORDER BY NAME` and add exclusions by exact key
or prefix through `metastorage().filter(...)` or the `metastorage.filters` property in `--config` XML.
See [`config/migration.xml`](config/migration.xml) for an example. Filters match source keys
case-insensitively before any user transformer runs.

Data structure cache/group names are preserved because collection metadata references
them. Atomics, sequences, references, stamped values, sets, queues, countdown latches,
semaphores and locks are supported. Volatile structures are rebased to the destination
cluster's start time. Semaphore permits acquired on source nodes are returned when the
destination state is initialized; locks are recreated unlocked. Lock waiters, conditions,
and pending signals are not transferred because their runtime threads and node IDs belong
to the source cluster.
Atomic sequences continue from their reserved high-water mark and can skip unused numbers.

## Completion and errors

With a thick source, partitions are interleaved by primary server and scanned explicitly on their current
primary. A topology/query failure terminates the migration rather than silently switching
to a backup. Readers and writers use a bounded queue and separate global rate limiters.

The first failure stops workers, closes active cursors and connections, and produces a
nonzero process exit code. Writes already acknowledged are retained; there is no rollback
or resume offset. Logs include stage/cache/partition information, partition durations
and counts, and a record summary every 20 seconds. Buffered writer counts represent submissions;
the final successful completion is emitted only after the destination acknowledges its buffers.

WAL control is external. For a clean persistent destination, disable WAL before the
migration and enable it and checkpoint afterward:

```shell
./control.sh --wal --disable
# Run the migration.
./control.sh --wal --enable && ./control.sh --checkpoint
```

## Starting point for debugging

`IgniteToIgniteMigrationTest.testSimpleMigration` creates two separate clusters and
migrates two small caches: `String -> String` and a mixed `Integer -> Object` cache
containing integers and `CustomData` values. `CustomData` has `name`, `age`, and
`city` fields; the test reads the deserialized object on the destination and checks
every field alongside the integer and string entries.

```shell
mvn -B -ntp -f modules/data-migration-ext/pom.xml test \
  "-Dtest=IgniteToIgniteMigrationTest#testSimpleMigration" -DFORK_COUNT_SET_TO_1
```
