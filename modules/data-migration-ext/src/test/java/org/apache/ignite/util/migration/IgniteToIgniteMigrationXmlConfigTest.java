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

import org.apache.ignite.IgniteException;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.apache.ignite.util.migration.endpoint.ThickClientIgniteMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientIgniteMigrationEndpoint;
import org.junit.Test;
import org.springframework.context.support.GenericApplicationContext;

import static org.apache.ignite.testframework.GridTestUtils.assertThrows;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.context;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.nodeConfiguration;
import static org.apache.ignite.util.migration.IgniteToIgniteMigrationCommandLine.thinConfiguration;

/** Spring XML connection configuration and cluster identity validation tests. */
public class IgniteToIgniteMigrationXmlConfigTest extends AbstractMigrationTest {
    /** Disables P2P on destination nodes when checking installed extension classes. */
    private boolean noDestP2p;

    /** {@inheritDoc} */
    @Override protected boolean isMultiJvm() {
        return noDestP2p;
    }

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String name) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(name);

        if (noDestP2p && name.startsWith(DEST))
            cfg.setPeerClassLoadingEnabled(false);

        return cfg;
    }

    /** Binary metadata transfer works without destination P2P when the extension is installed on servers. */
    @Test
    public void testBinaryMetadataWithoutPeerClassLoading() throws Exception {
        noDestP2p = true;

        startClusters();

        src.createCache(new org.apache.ignite.configuration.CacheConfiguration<Integer, Object>("binary-no-p2p"))
            .put(1, src.binary().builder("migration.NoP2pType").setField("field", 42).build());

        assertEquals(0, IgniteToIgniteMigrationCommandLine.run(
            "--src-client-node-config", "migration/source.xml",
            "--dest-client-node-config", "migration/no-p2p.xml",
            "--skip-cdc-info"));

        assertNotNull(dest.binary().type("migration.NoP2pType"));
        assertEquals(42, (int)dest.cache("binary-no-p2p").<Integer, org.apache.ignite.binary.BinaryObject>withKeepBinary()
            .get(1).field("field"));
    }

    /** A valid XML with one IgniteConfiguration bean loads and produces a client-mode configuration. */
    @Test
    public void testValidXml() throws Exception {
        try (GenericApplicationContext ctx = context("migration/source.xml")) {
            IgniteConfiguration cfg = nodeConfiguration(ctx, "source");

            assertTrue(cfg.isClientMode());
            assertEquals(TcpDiscoverySpi.class, cfg.getDiscoverySpi().getClass());

            TcpDiscoverySpi disco = (TcpDiscoverySpi)cfg.getDiscoverySpi();
            assertTrue(disco.getIpFinder() instanceof TcpDiscoveryVmIpFinder);
        }
    }

    /** XML without an IgniteConfiguration bean is rejected. */
    @Test
    public void testNoIgniteConfiguration() throws Exception {
        try (GenericApplicationContext ctx = context("migration/no-ignite.xml")) {
            assertThrows(
                null,
                () -> nodeConfiguration(ctx, "source"),
                IllegalArgumentException.class,
                "Expected exactly one IgniteConfiguration bean for source.");
        }
    }

    /** XML with multiple IgniteConfiguration beans is rejected. */
    @Test
    public void testTwoIgniteConfigurations() throws Exception {
        try (GenericApplicationContext ctx = context("migration/two-ignite.xml")) {
            assertThrows(
                null,
                () -> nodeConfiguration(ctx, "destination"),
                IllegalArgumentException.class,
                "Expected exactly one IgniteConfiguration bean for destination.");
        }
    }

    /** Thin-client XML requires exactly one ClientConfiguration bean and loads its addresses. */
    @Test
    public void testThinClientXml() throws Exception {
        try (GenericApplicationContext ctx = context("migration/source-thin.xml")) {
            ClientConfiguration cfg = thinConfiguration(IgniteToIgniteMigrationCommandLine.parse(
                "--src-thin-config", "source.xml", "--dest-thin-config", "destination.xml"), AbstractMigrationTest.SRC, ctx);

            assertEquals("127.0.0.1:10800", cfg.getAddresses()[0]);
        }
    }

    /** Thin-client connection XML rejects zero or multiple ClientConfiguration beans. */
    @Test
    public void testInvalidThinClientXml() throws Exception {
        try (GenericApplicationContext ctx = context("migration/no-ignite.xml")) {
            assertThrows(null, () -> thinConfiguration(IgniteToIgniteMigrationCommandLine.parse(
                "--src-thin-config", "source.xml", "--dest-thin-config", "destination.xml"), AbstractMigrationTest.SRC, ctx),
                IllegalArgumentException.class,
                "Expected exactly one ClientConfiguration bean for src thin-client configuration");
        }

        try (GenericApplicationContext ctx = context("migration/two-thin.xml")) {
            assertThrows(null, () -> thinConfiguration(IgniteToIgniteMigrationCommandLine.parse(
                "--src-thin-config", "source.xml", "--dest-thin-config", "destination.xml"), AbstractMigrationTest.DEST, ctx),
                IllegalArgumentException.class,
                "Expected exactly one ClientConfiguration bean for dest thin-client configuration");
        }
    }

    /** Migration rejects thick-client endpoints connected to the same cluster. */
    @Test
    public void testSameCluster() throws Exception {
        startClusters();

        assertThrows(log, () -> {
            IgniteToIgniteMigration.start(
                ThickClientIgniteMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true)),
                ThickClientIgniteMigrationEndpoint.create(getConfiguration(SRC + "-writer").setClientMode(true)),
                new IgniteToIgniteMigrationConfiguration().logger(log));

            return null;
        }, IgniteException.class, "Source and destination must be different clusters.");

        assertEquals(CLUSTER_NODES, src.cluster().nodes().size());
    }

    /** Migration rejects mixed thick/thin endpoints connected to the same cluster. */
    @Test
    public void testSameClusterMixedClients() throws Exception {
        startClusters();

        assertThrows(log, () -> {
            IgniteToIgniteMigration.start(
                ThickClientIgniteMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true)),
                ThinClientIgniteMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(SRC + "-0"))),
                new IgniteToIgniteMigrationConfiguration().logger(log));

            return null;
        }, IgniteException.class, "Source and destination must be different clusters.");

        assertEquals(CLUSTER_NODES, src.cluster().nodes().size());
    }
}
