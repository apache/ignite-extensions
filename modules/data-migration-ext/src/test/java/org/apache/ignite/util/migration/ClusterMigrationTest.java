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
import org.apache.ignite.util.migration.endpoint.ThickClientMigrationEndpoint;
import org.apache.ignite.util.migration.endpoint.ThinClientMigrationEndpoint;
import org.junit.Test;

import static org.apache.ignite.testframework.GridTestUtils.assertThrows;

/** Cluster identity validation tests. */
public class ClusterMigrationTest extends AbstractMigrationTest {
    /** */
    @Test
    public void testSameCluster() throws Exception {
        startClusters();

        assertThrows(log, () -> {
            IgniteToIgniteMigration.start(
                ThickClientMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true)),
                ThickClientMigrationEndpoint.create(getConfiguration(SRC + "-writer").setClientMode(true)),
                new IgniteToIgniteMigrationConfiguration().logger(log));

            return null;
        }, IgniteException.class, "Source and destination must be different clusters.");

        assertEquals(CLUSTER_NODES, src.cluster().nodes().size());
    }

    /** */
    @Test
    public void testSameClusterMixedClients() throws Exception {
        startClusters();

        assertThrows(log, () -> {
            IgniteToIgniteMigration.start(
                ThickClientMigrationEndpoint.create(getConfiguration(SRC + "-reader").setClientMode(true)),
                ThinClientMigrationEndpoint.create(new ClientConfiguration().setAddresses(thinAddress(SRC + "-0"))),
                new IgniteToIgniteMigrationConfiguration().logger(log));

            return null;
        }, IgniteException.class, "Source and destination must be different clusters.");

        assertEquals(CLUSTER_NODES, src.cluster().nodes().size());
    }
}
