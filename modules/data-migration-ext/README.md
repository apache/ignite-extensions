# Apache Ignite Data Migration Extension

This module provides a utility for migrating data and cache configurations between Apache Ignite clusters.

## Installation

Build the module from the extensions repository root:

```shell
mvn clean install -f modules/data-migration-ext -Pcheckstyle,extension-release,skip-docs -DskipTests
ls modules/data-migration-ext/target/data-migration-ext-bin.zip
```

The ZIP contains the launcher, extension JAR, and example configurations. Use an Ignite installation with a matching
version; Ignite supplies the core and Spring libraries.

Set `IGNITE_HOME` to the root of that installation. In the Ignite home directory, unpack and install the extension:

```shell
cd "$IGNITE_HOME"
unzip /path/to/ignite-extensions/modules/data-migration-ext/target/data-migration-ext-bin.zip
cp -r data-migration-ext/* .
rm -r data-migration-ext
```

The launcher is installed at `$IGNITE_HOME/bin/ignite-to-ignite.sh` and the examples at
`$IGNITE_HOME/examples/config/migration`.

See the [Data Migration Extension documentation](../../docs/_docs/migration/migration-utility.adoc) for usage,
configuration, and limitations.
