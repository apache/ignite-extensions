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

package org.apache.ignite.util.migration.category.type;

import java.util.List;
import java.util.Map;
import org.apache.ignite.IgniteLogger;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.processors.marshaller.MappedName;
import org.apache.ignite.util.migration.IgniteMigrationCategory;
import org.apache.ignite.util.migration.IgniteMigrationConsumer;
import org.apache.ignite.util.migration.category.AbstractCategoryTransferrer;

/** Provides type mappings from a connected source. */
public class TypeMappingsTransferrer extends AbstractCategoryTransferrer<IgniteEx, TypeMappingMigrationEntity> {
    /**
     * @param from Migration source.
     * @param log Logger.
     */
    public TypeMappingsTransferrer(IgniteEx from, IgniteLogger log) {
        super(from, IgniteMigrationCategory.TYPE_MAPPING, TypeMappingMigrationEntity.class, log);
    }

    /** {@inheritDoc} */
    @Override protected void doTransfer(IgniteMigrationConsumer<?> dest) {
        List<Map<Integer, MappedName>> mappings = origin.context().marshallerContext().getCachedMappings();

        for (int platform = 0; platform < mappings.size(); platform++) {
            for (Map.Entry<Integer, MappedName> entry : mappings.get(platform).entrySet()) {
                TypeMappingMigrationEntity mapping = new TypeMappingMigrationEntity(
                    (byte)platform,
                    entry.getKey(),
                    entry.getValue().className()
                );

                transferEntity(dest, mapping);
            }
        }
    }

    /** {@inheritDoc} */
    @Override protected String entityDescription(TypeMappingMigrationEntity mapping) {
        return "type mapping [name='" + mapping.typeName() + "', typeId=" + mapping.typeId() +
            ", platformId=" + mapping.platformId() + "]";
    }
}
