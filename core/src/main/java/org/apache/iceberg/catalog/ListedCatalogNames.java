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
package org.apache.iceberg.catalog;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * A catalog's names as its own methods answer them, each the first time it is needed, kept from
 * then on ({@link CatalogNames#of}).
 */
final class ListedCatalogNames implements CatalogNames {
  private final Catalog catalog;
  private final Map<Namespace, Boolean> exists = Maps.newHashMap();
  private final Map<Namespace, List<Namespace>> namespaces = Maps.newHashMap();
  private final Map<Namespace, Set<TableIdentifier>> tables = Maps.newHashMap();
  private final Map<Namespace, Set<TableIdentifier>> views = Maps.newHashMap();

  ListedCatalogNames(Catalog catalog) {
    this.catalog = catalog;
  }

  @Override
  public boolean namespaceExists(Namespace namespace) {
    if (namespace.isEmpty() || !(catalog instanceof SupportsNamespaces)) {
      return true;
    }

    return exists.computeIfAbsent(
        namespace, ns -> ((SupportsNamespaces) catalog).namespaceExists(ns));
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) {
    if (!(catalog instanceof SupportsNamespaces) || !namespaceExists(namespace)) {
      return ImmutableList.of();
    }

    return namespaces.computeIfAbsent(
        namespace,
        ns -> {
          try {
            return ImmutableList.copyOf(((SupportsNamespaces) catalog).listNamespaces(ns));
          } catch (NoSuchNamespaceException e) {
            return ImmutableList.of();
          }
        });
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    return ImmutableList.copyOf(tables(namespace));
  }

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    return ImmutableList.copyOf(views(namespace));
  }

  @Override
  public boolean tableExists(TableIdentifier identifier) {
    return tables(identifier.namespace()).contains(identifier);
  }

  @Override
  public boolean viewExists(TableIdentifier identifier) {
    if (!(catalog instanceof ViewCatalog)) {
      return false;
    }

    try {
      return views(identifier.namespace()).contains(identifier);
    } catch (UnsupportedOperationException e) {
      // a catalog without views (JdbcCatalog on its V0 schema)
      return false;
    }
  }

  private Set<TableIdentifier> tables(Namespace namespace) {
    return listed(tables, namespace, catalog::listTables);
  }

  private Set<TableIdentifier> views(Namespace namespace) {
    if (!(catalog instanceof ViewCatalog)) {
      throw new UnsupportedOperationException("Catalog does not support views: " + catalog);
    }

    return listed(views, namespace, ((ViewCatalog) catalog)::listViews);
  }

  /** {@code namespace}'s listing, by {@code list} the first time; none where it is absent. */
  private Set<TableIdentifier> listed(
      Map<Namespace, Set<TableIdentifier>> listings,
      Namespace namespace,
      Function<Namespace, List<TableIdentifier>> list) {
    if (!namespaceExists(namespace)) {
      return ImmutableSet.of();
    }

    Set<TableIdentifier> listing = listings.get(namespace);
    if (listing == null) {
      try {
        listing = ImmutableSet.copyOf(list.apply(namespace));
      } catch (NoSuchNamespaceException e) {
        listing = ImmutableSet.of();
      }

      listings.put(namespace, listing);
    }

    return listing;
  }
}
