/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink;

import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * A {@link HadoopCatalog} that keeps track of its instances that were initialized and not closed
 * since, by catalog name, so that a test can check that what loads a catalog closes it.
 */
public class OpenCountingCatalog extends HadoopCatalog {
  private static final Set<OpenCountingCatalog> OPEN = ConcurrentHashMap.newKeySet();

  /** A name no other test's catalog has. */
  public static String uniqueName() {
    return "counting-" + UUID.randomUUID();
  }

  /** A loader of the named catalog, on the warehouse of a test's catalog. */
  public static CatalogLoader loader(String name, String warehouse) {
    return CatalogLoader.custom(
        name,
        ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse),
        new Configuration(),
        OpenCountingCatalog.class.getName());
  }

  /** A loader of one table of the named catalog. */
  public static TableLoader tableLoader(String name, String warehouse, TableIdentifier identifier) {
    return TableLoader.fromCatalog(loader(name, warehouse), identifier);
  }

  /** The number of instances of the named catalog that were initialized and not closed. */
  public static long open(String name) {
    return OPEN.stream().filter(catalog -> catalog.name().equals(name)).count();
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    super.initialize(name, properties);
    OPEN.add(this);
  }

  @Override
  public void close() throws IOException {
    try {
      super.close();
    } finally {
      OPEN.remove(this);
    }
  }
}
