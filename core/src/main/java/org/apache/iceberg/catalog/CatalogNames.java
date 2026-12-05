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

/**
 * The names a catalog holds as of a read of it: its namespaces, and the tables and views in each. A
 * catalog transaction ({@link BaseCatalogTransaction}) checks the names it stages against them, and
 * lists from them, reading them once, when it first needs them, and keeping them until it ends: so
 * its checks cost one read of the catalog, not one a name. They may be stale by the time the
 * transaction commits, which is why its commit checks every name again where it takes effect.
 *
 * <p>A catalog that can read all of its names at once supplies its own ({@link
 * BaseCatalogTransaction#BaseCatalogTransaction(Catalog, CatalogTransaction.IsolationLevel,
 * java.util.function.Supplier)}); any other has {@link #of(Catalog)}'s, which asks the catalog for
 * each namespace's existence and listings the first time it needs them.
 *
 * <p>A namespace the names lack holds nothing: its listings are empty. The names need not be
 * thread-safe: a transaction is used from one thread at a time.
 */
public interface CatalogNames {

  /** Whether {@code namespace} exists. The empty namespace does. */
  boolean namespaceExists(Namespace namespace);

  /** The namespaces directly in {@code namespace}; none if it does not exist. */
  List<Namespace> listNamespaces(Namespace namespace);

  /** The tables in {@code namespace}; none if it does not exist. */
  List<TableIdentifier> listTables(Namespace namespace);

  /**
   * The views in {@code namespace}; none if it does not exist.
   *
   * @throws UnsupportedOperationException if the catalog has no views
   */
  List<TableIdentifier> listViews(Namespace namespace);

  /** Whether a table has {@code identifier}. */
  default boolean tableExists(TableIdentifier identifier) {
    return listTables(identifier.namespace()).contains(identifier);
  }

  /** Whether a view has {@code identifier}: never, in a catalog without views. */
  default boolean viewExists(TableIdentifier identifier) {
    try {
      return listViews(identifier.namespace()).contains(identifier);
    } catch (UnsupportedOperationException e) {
      return false;
    }
  }

  /**
   * The names of {@code catalog}, asked of it as they are needed: a namespace's existence ({@link
   * SupportsNamespaces#namespaceExists}) the first time any question names it, and its tables,
   * views and child namespaces (its {@code listTables}, {@code listViews} and {@code
   * listNamespaces}) the first time a question needs each; each answer is kept. Nothing is asked of
   * a namespace it found absent.
   */
  static CatalogNames of(Catalog catalog) {
    return new ListedCatalogNames(catalog);
  }
}
