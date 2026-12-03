# Apache Ignite Data Migration Extension

This module provides a utility for migrating data and cache configurations between Apache Ignite clusters.

## Installation

Build the module from the extensions repository root:

```shell
mvn clean install -f modules/data-migration-ext -Pcheckstyle,extension-release,skip-docs -DskipTests
ls modules/data-migration-ext/target/data-migration-ext-bin.zip
```

The binary distribution is created at `modules/data-migration-ext/target/data-migration-ext-bin.zip`.
It contains the launcher, extension JAR, and example configurations. Use an Ignite installation with a matching version;
Ignite core and Spring libraries are supplied by Ignite.

Set `IGNITE_HOME` to the root of that installation. In the Ignite home directory, unpack and install the extension:

```shell
cd "$IGNITE_HOME"
unzip /path/to/ignite-extensions/modules/data-migration-ext/target/data-migration-ext-bin.zip
cp -r data-migration-ext/* .
rm -r data-migration-ext
```

The ZIP can be removed from the extensions checkout after installation if it is no longer needed.

The launcher is installed at `$IGNITE_HOME/bin/ignite-to-ignite.sh`, the extension JAR at
`$IGNITE_HOME/libs/data-migration-ext`, and examples at `$IGNITE_HOME/examples/config/migration`.

See the [Data Migration Extension documentation](../../docs/_docs/data-migration/data-migration.adoc) for usage,
configuration, and limitations.
