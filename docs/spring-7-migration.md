<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Spring 7 integration release line

The current development line targets Java 17 and Spring Framework 7.0.10. The Spring Data extension targets Spring Data Commons 4.0.8; the embedded and thin-client Boot extensions target Spring Boot 4.0.9. The Session extension uses Spring Session 4.0.5, Spring Security 7.0.8, and Jakarta Servlet 6.1.

These are development-checkout dependencies, not a statement that the snapshot extensions have been published. Use matching available Ignite artifacts and the migrated extension release when consuming this work.

## Upgrading an application

- Keep Ignite core and `ignite-spring` on the same Ignite version. Build/install the updated Ignite parent and artifacts before building this repository: its parent is resolved through Maven, not from the sibling checkout.
- Supply a consistent Spring 7 dependency graph for standalone integrations. Cache and Data dependencies declared as `provided` must be supplied by the consuming application. Spring Boot is required only for the Boot extensions.
- Use the migrated Ignite Data extension with Spring Data 4. Replacing Framework dependencies while retaining Spring Data 3.5 is insufficient: that generation references removed Framework APIs. The Boot extensions in this checkout select the local Data extension's `3.2.0-SNAPSHOT` coordinate so reactor builds test the migrated implementation.
- Existing repository interfaces, declared and derived queries, expression bindings, projections, synchronous caching, transaction behavior, and XML configuration remain the application-facing contracts. Custom code that constructs `IgniteRepositoryQuery` directly must now supply a `ValueExpressionDelegate` instead of the removed `QueryMethodEvaluationContextProvider`.
- Boot applications must use Boot 4. Existing configuration property prefixes and custom-bean backoff remain unchanged. Repository autoconfiguration backs off when Spring Data is absent. The examples no longer exclude JDBC autoconfiguration because they do not include Boot's JDBC module.
- Servlet applications using the Session extension need a Servlet 6.1 container. Remove obsolete `javax.servlet` dependencies; do not mechanically rename Java SE `javax.sql` or JCache `javax.cache` imports.
- Inspect the resolved dependency tree and packaged runtime for old Spring Framework modules, `spring-jcl`, and Servlet 6.0. Commons Logging replaces Spring JCL. Do not copy older Spring JARs from a binary distribution into the same application.

Spring 6/Boot 3 applications should remain on a compatible earlier integration release. This line does not provide a dual-major compatibility shim. Async cache retrieval, AOT/native-image support, and OSGi bundle certification are outside this migration.

## Validation

Use JDK 17 for the migration acceptance checks. The core checkout's `surefire-fork-count-1` profile enables the forked test JVM and its required module opens. Build peer-deployment fixtures before running the complete core Spring suite. The extension parent already configures a forked test JVM.

Run the existing Spring, URI deployment, repository, cache, transaction, Boot, and Session integration suites. Both embedded and thin-client repository tests cover mixed expression/indexed query parameters and quoted literals. Session tests exercise the actual configured servlet filter across requests and invalidation. Boot tests cover startup with optional Spring Data classes filtered out.

The historical cache/transaction compatibility matrices retain their previous combinations and add the currently resolved Spring version only for the current Ignite version. A full historical matrix run is separate from validating the new Spring 7/current-Ignite pair. Confirm nonzero test counts when selecting parameterized cases.

## Upstream references

- [Spring Framework 7 release notes](https://github.com/spring-projects/spring-framework/wiki/Spring-Framework-7.0-Release-Notes)
- [Spring Data 2025.1 migration notes](https://github.com/spring-projects/spring-data-commons/wiki/Spring-Data-2025.1-Release-Notes)
- [Spring Boot 4 migration guide](https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-4.0-Migration-Guide)
- [Boot 4.0 managed dependency coordinates](https://docs.spring.io/spring-boot/4.0/appendix/dependency-versions/coordinates.html)
