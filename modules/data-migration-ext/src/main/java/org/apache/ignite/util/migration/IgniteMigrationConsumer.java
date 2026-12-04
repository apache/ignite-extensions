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

import java.util.List;

/** Migration destination. */
public interface IgniteMigrationConsumer<T> extends IgniteMigrationOrigin<T> {
    /**
     * Accepts one transferred entity.
     *
     * @param <ENTITY> Type of entity to transfer.
     * @param category Data category.
     * @param entity Entity to accept.
     */
    <ENTITY> void accept(IgniteMigrationCategory category, ENTITY entity);

    /**
     * Accepts a batch of transferred entities.
     *
     * @param <ENTITY> Type of entity to transfer.
     * @param category Data category.
     * @param entities Entities to accept.
     */
    default <ENTITY> void acceptAll(IgniteMigrationCategory category, List<ENTITY> entities) {
        for (Object entity : entities)
            accept(category, entity);
    }

    /**
     * Checks whether this destination supports a migration category. By default, all categories are supported.
     *
     * @param category Data category.
     * @return {@code true} if the category is supported.
     */
    default boolean supports(IgniteMigrationCategory category) {
        return true;
    }
}
