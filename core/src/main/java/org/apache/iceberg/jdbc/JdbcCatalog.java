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
package org.apache.iceberg.jdbc;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.BaseCatalogTransaction;
import org.apache.iceberg.catalog.CatalogCommit;
import org.apache.iceberg.catalog.CatalogNames;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.ImmutableCatalogCommit;
import org.apache.iceberg.catalog.ImmutableTableChange;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.NamespaceChange;
import org.apache.iceberg.catalog.SupportsCatalogTransactions;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableChange;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewChange;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.hadoop.Configurable;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.view.BaseMetastoreViewCatalog;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewOperations;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JdbcCatalog extends BaseMetastoreViewCatalog
    implements Configurable<Object>, SupportsNamespaces, SupportsCatalogTransactions {

  public static final String PROPERTY_PREFIX = "jdbc.";
  private static final String NAMESPACE_EXISTS_PROPERTY = "exists";
  private static final Logger LOG = LoggerFactory.getLogger(JdbcCatalog.class);
  private static final Joiner SLASH = Joiner.on("/");
  // as many as a table commit makes by default (commit.retry.num-retries 4, and the first)
  private static final int SET_PROPERTIES_ATTEMPTS = 5;
  static final String VIEW_WARNING_LOG_MESSAGE =
      "JDBC catalog is initialized without view support. To auto-migrate the database's schema and enable view support, set jdbc.schema-version=V1";

  private FileIO io;
  private String catalogName = "jdbc";
  private String warehouseLocation;
  private Object conf;
  private JdbcClientPool connections;
  private Map<String, String> catalogProperties;
  private boolean uniqueTableLocation;
  private final Function<Map<String, String>, FileIO> ioBuilder;
  private final Function<Map<String, String>, JdbcClientPool> clientPoolBuilder;
  private boolean initializeCatalogTables;
  private CloseableGroup closeableGroup;
  private JdbcUtil.SchemaVersion schemaVersion = JdbcUtil.SchemaVersion.V0;

  public JdbcCatalog() {
    this(null, null, true);
  }

  public JdbcCatalog(
      Function<Map<String, String>, FileIO> ioBuilder,
      Function<Map<String, String>, JdbcClientPool> clientPoolBuilder,
      boolean initializeCatalogTables) {
    this.ioBuilder = ioBuilder;
    this.clientPoolBuilder = clientPoolBuilder;
    this.initializeCatalogTables = initializeCatalogTables;
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    Preconditions.checkNotNull(properties, "Invalid catalog properties: null");
    String uri = properties.get(CatalogProperties.URI);
    Preconditions.checkNotNull(uri, "JDBC connection URI is required");

    String inputWarehouseLocation = properties.get(CatalogProperties.WAREHOUSE_LOCATION);
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(inputWarehouseLocation),
        "Cannot initialize JDBCCatalog because warehousePath must not be null or empty");

    this.warehouseLocation = LocationUtil.stripTrailingSlash(inputWarehouseLocation);
    this.catalogProperties = ImmutableMap.copyOf(properties);
    this.uniqueTableLocation =
        PropertyUtil.propertyAsBoolean(
            properties,
            CatalogProperties.UNIQUE_TABLE_LOCATION,
            CatalogProperties.UNIQUE_TABLE_LOCATION_DEFAULT);

    if (name != null) {
      this.catalogName = name;
    }

    if (null != ioBuilder) {
      this.io = ioBuilder.apply(properties);
    } else {
      String ioImpl =
          properties.getOrDefault(
              CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.hadoop.HadoopFileIO");
      this.io = CatalogUtil.loadFileIO(ioImpl, properties, conf);
    }

    LOG.debug("Connecting to JDBC database {}", uri);
    if (null != clientPoolBuilder) {
      this.connections = clientPoolBuilder.apply(properties);
    } else {
      this.connections = new JdbcClientPool(uri, properties);
    }

    this.initializeCatalogTables =
        PropertyUtil.propertyAsBoolean(
            properties, JdbcUtil.INIT_CATALOG_TABLES_PROPERTY, initializeCatalogTables);
    if (initializeCatalogTables) {
      initializeCatalogTables();
    }

    updateSchemaIfRequired();

    this.closeableGroup = new CloseableGroup();
    closeableGroup.addCloseable(metricsReporter());
    closeableGroup.addCloseable(connections);
    closeableGroup.addCloseable(io);
    closeableGroup.setSuppressCloseFailure(true);
  }

  private void atomicCreateTable(String tableName, String sqlCommand, String reason)
      throws SQLException, InterruptedException {
    connections.run(
        conn -> {
          DatabaseMetaData dbMeta = conn.getMetaData();

          // check the existence of a table name
          Predicate<String> tableTest =
              name -> {
                try (ResultSet result =
                    dbMeta.getTables(
                        null /* catalog name */,
                        null /* schemaPattern */,
                        name /* tableNamePattern */,
                        null /* types */)) {
                  return result.next();
                } catch (SQLException e) {
                  return false;
                }
              };

          // some databases force table name to upper case -- check that last.
          Predicate<String> tableExists =
              name -> tableTest.test(name) || tableTest.test(name.toUpperCase(Locale.ROOT));

          if (tableExists.test(tableName)) {
            return true;
          }

          LOG.debug("Creating table {} {}", tableName, reason);
          try (PreparedStatement stmt = conn.prepareStatement(sqlCommand)) {
            stmt.execute();
            return true;
          } catch (SQLException e) {
            // see if table was created by another thread or process.
            if (tableExists.test(tableName)) {
              return true;
            }
            throw e;
          }
        });
  }

  private void initializeCatalogTables() {
    LOG.trace("Creating database tables (if missing) to store iceberg catalog");

    try {
      atomicCreateTable(
          JdbcUtil.CATALOG_TABLE_VIEW_NAME,
          JdbcUtil.V0_CREATE_CATALOG_SQL,
          "to store iceberg catalog tables");
      atomicCreateTable(
          JdbcUtil.NAMESPACE_PROPERTIES_TABLE_NAME,
          JdbcUtil.CREATE_NAMESPACE_PROPERTIES_TABLE_SQL,
          "to store iceberg catalog namespace properties");
    } catch (SQLTimeoutException e) {
      throw new UncheckedSQLException(e, "Cannot initialize JDBC catalog: Query timed out");
    } catch (SQLTransientConnectionException | SQLNonTransientConnectionException e) {
      throw new UncheckedSQLException(e, "Cannot initialize JDBC catalog: Connection failed");
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Cannot initialize JDBC catalog");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedInterruptedException(e, "Interrupted in call to initialize");
    }
  }

  private void updateSchemaIfRequired() {
    try {
      connections.run(
          conn -> {
            DatabaseMetaData dbMeta = conn.getMetaData();
            try (ResultSet typeColumn =
                dbMeta.getColumns(
                    null, null, JdbcUtil.CATALOG_TABLE_VIEW_NAME, JdbcUtil.RECORD_TYPE)) {
              if (typeColumn.next()) {
                LOG.debug("{} already supports views", JdbcUtil.CATALOG_TABLE_VIEW_NAME);
                schemaVersion = JdbcUtil.SchemaVersion.V1;
                return true;
              } else {
                if (PropertyUtil.propertyAsString(
                        catalogProperties,
                        JdbcUtil.SCHEMA_VERSION_PROPERTY,
                        JdbcUtil.SchemaVersion.V0.name())
                    .equalsIgnoreCase(JdbcUtil.SchemaVersion.V1.name())) {
                  LOG.debug(
                      "{} is being updated to support views", JdbcUtil.CATALOG_TABLE_VIEW_NAME);
                  schemaVersion = JdbcUtil.SchemaVersion.V1;
                  return executeV1CatalogUpdate(conn);
                } else {
                  LOG.warn(VIEW_WARNING_LOG_MESSAGE);
                  return true;
                }
              }
            }
          });
    } catch (SQLTimeoutException e) {
      throw new UncheckedSQLException(e, "Cannot update JDBC catalog: Query timed out");
    } catch (SQLTransientConnectionException | SQLNonTransientConnectionException e) {
      throw new UncheckedSQLException(e, "Cannot update JDBC catalog: Connection failed");
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Cannot check and eventually update SQL schema");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedInterruptedException(e, "Interrupted in call to initialize");
    }
  }

  private static boolean executeV1CatalogUpdate(Connection conn) throws SQLException {
    try (PreparedStatement stmt = conn.prepareStatement(JdbcUtil.V1_UPDATE_CATALOG_SQL)) {
      return stmt.execute();
    }
  }

  /**
   * Creates a catalog transaction of either isolation level ({@link BaseCatalogTransaction}), whose
   * name checks read the catalog's names as {@link TransactionNames} reads them.
   */
  @Override
  public CatalogTransaction createTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    return new BaseCatalogTransaction(this, isolationLevel, TransactionNames::new);
  }

  /**
   * A table a catalog transaction has found absent stages its create without a lookup: the
   * operations of a table that does not exist hold nothing a create needs, and the transaction's
   * commit checks the name ({@link JdbcCatalogCommit}).
   */
  @Override
  protected boolean createsAbsentTablesUnread() {
    return true;
  }

  /**
   * The catalog's names for a catalog transaction's checks ({@link CatalogNames}): every namespace
   * in two queries, of the namespaces the catalog table's rows and the namespace properties' rows
   * name, the first time the transaction asks about a namespace; and a namespace's tables and views
   * in one query, the first time it asks about a name there. A namespace exists where a row names
   * it or a namespace below it, as {@link #namespaceExists} decides. Names are compared exactly: on
   * a database whose comparisons ignore case (SQLite's {@code LIKE}, which namespaceExists uses for
   * the namespaces below one; MySQL's default collation), a name that differs from an existing one
   * only in case passes the transaction's check, and the commit refuses it.
   */
  private class TransactionNames implements CatalogNames {
    private Set<String> namespaces = null;
    private final Map<Namespace, Set<TableIdentifier>> tables = Maps.newHashMap();
    private final Map<Namespace, Set<TableIdentifier>> views = Maps.newHashMap();

    /** Every namespace, by its name as a row holds it, and each namespace above one. */
    private Set<String> namespaces() {
      if (namespaces == null) {
        List<String> named = Lists.newArrayList();
        named.addAll(
            fetch(
                row -> row.getString(JdbcUtil.TABLE_NAMESPACE),
                JdbcUtil.LIST_ALL_NAMESPACES_SQL,
                catalogName));
        named.addAll(
            fetch(
                row -> row.getString(JdbcUtil.NAMESPACE_NAME),
                JdbcUtil.LIST_ALL_PROPERTY_NAMESPACES_SQL,
                catalogName));
        Set<String> all = Sets.newTreeSet();
        for (String namespace : named) {
          for (int dot = namespace.indexOf('.'); dot >= 0; dot = namespace.indexOf('.', dot + 1)) {
            all.add(namespace.substring(0, dot));
          }

          all.add(namespace);
        }

        this.namespaces = all;
      }

      return namespaces;
    }

    @Override
    public boolean namespaceExists(Namespace namespace) {
      return namespace.isEmpty() || namespaces().contains(JdbcUtil.namespaceToString(namespace));
    }

    @Override
    public List<Namespace> listNamespaces(Namespace namespace) {
      if (!namespaceExists(namespace)) {
        return ImmutableList.of();
      }

      List<Namespace> children = Lists.newArrayList();
      for (String name : namespaces()) {
        Namespace child = JdbcUtil.stringToNamespace(name);
        if (child.length() == namespace.length() + 1
            && Arrays.equals(
                Arrays.copyOf(child.levels(), namespace.length()), namespace.levels())) {
          children.add(child);
        }
      }

      return children;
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
      return schemaVersion == JdbcUtil.SchemaVersion.V1
          && views(identifier.namespace()).contains(identifier);
    }

    private Set<TableIdentifier> tables(Namespace namespace) {
      list(namespace);
      return tables.get(namespace);
    }

    private Set<TableIdentifier> views(Namespace namespace) {
      if (schemaVersion != JdbcUtil.SchemaVersion.V1) {
        throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
      }

      list(namespace);
      return views.get(namespace);
    }

    /** Reads the tables and views in {@code namespace}, in one query, the first time. */
    private void list(Namespace namespace) {
      if (tables.containsKey(namespace)) {
        return;
      }

      Set<TableIdentifier> namespaceTables = Sets.newLinkedHashSet();
      Set<TableIdentifier> namespaceViews = Sets.newLinkedHashSet();
      if (namespaceExists(namespace)) {
        boolean typed = schemaVersion == JdbcUtil.SchemaVersion.V1;
        // every row in the namespace, a table's or a view's: the V0 schema has no views
        List<Map.Entry<String, Boolean>> rows =
            fetch(
                row ->
                    new AbstractMap.SimpleImmutableEntry<>(
                        row.getString(JdbcUtil.TABLE_NAME),
                        typed
                            && JdbcUtil.VIEW_RECORD_TYPE.equals(
                                row.getString(JdbcUtil.RECORD_TYPE))),
                JdbcUtil.V0_LIST_TABLE_SQL,
                catalogName,
                JdbcUtil.namespaceToString(namespace));
        for (Map.Entry<String, Boolean> row : rows) {
          TableIdentifier identifier = TableIdentifier.of(namespace, row.getKey());
          (row.getValue() ? namespaceViews : namespaceTables).add(identifier);
        }
      }

      tables.put(namespace, namespaceTables);
      views.put(namespace, namespaceViews);
    }
  }

  /**
   * Commits a catalog transaction in one database transaction: all of it, or none.
   *
   * <p>The JDBC catalog judges a table by its whole version, its metadata location: each table the
   * transaction changes, and under {@link CatalogTransaction.IsolationLevel#SERIALIZABLE} each
   * table it read, must still have the metadata location the transaction first read, whatever
   * changed. The commit first writes a metadata file for each table it updates (its updates applied
   * to the version read) and for each table it creates. Then one database transaction checks every
   * table it reads or changes, locking their rows where the database supports {@code SELECT ... FOR
   * UPDATE}, and applies the commit's effects in {@link CatalogCommit}'s order: namespace creates
   * and property changes, as {@link #createNamespace}, {@link #setProperties} and {@link
   * #removeProperties} store them; each table's update, rename and drop, each conditioned on the
   * metadata location read; the tables created, in namespaces that exist then; and the namespace
   * drops, of namespaces that then hold no tables or namespaces ({@link JdbcCatalogCommit}).
   *
   * <p>If a condition fails, the database transaction rolls back, the metadata files the commit
   * wrote are deleted, and the commit fails with a {@link CommitFailedException}; where a changed
   * table's own requirements fail against its current version, the exception says which. Once the
   * database transaction commits, each table the commit drops with purge has its files deleted, as
   * {@link #dropTable(TableIdentifier, boolean)} deletes them.
   *
   * @throws CommitStateUnknownException if the database's answer to the COMMIT was lost and no
   *     table names a metadata file the commit wrote
   */
  @Override
  public void commitTransaction(CatalogCommit commit) {
    Preconditions.checkArgument(commit != null, "Invalid catalog commit: null");
    JdbcCatalogCommit statements = new JdbcCatalogCommit(catalogName, schemaVersion);
    commit.namespaceChanges().forEach(change -> statements.change(namespaceChange(change)));
    commit
        .reads()
        .forEach(
            read -> statements.expect(read.identifier(), read.metadata().metadataFileLocation()));

    Map<TableIdentifier, TableCommit> tableCommits = Maps.newHashMap();
    Map<TableIdentifier, TableMetadata[]> updated = Maps.newHashMap();
    List<String> written = Lists.newArrayList();
    try {
      Set<TableIdentifier> changed = Sets.newHashSet();
      for (TableChange change : commit.tableChanges()) {
        Preconditions.checkArgument(
            changed.add(change.identifier()), "Cannot change %s twice", change.identifier());
        stage(change, statements, updated, written);
        if (change.commit() != null) {
          tableCommits.put(change.identifier(), change.commit());
        }
      }

      for (Map.Entry<TableIdentifier, TableMetadata> created : commit.createdTables().entrySet()) {
        TableIdentifier identifier = created.getKey();
        String location =
            new JdbcTableOperations(
                    connections, io, catalogName, identifier, catalogProperties, schemaVersion)
                .writeCreatedMetadata(created.getValue());
        written.add(location);
        statements.create(identifier, location);
      }

      if (commit.hasViewChanges() && schemaVersion != JdbcUtil.SchemaVersion.V1) {
        throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
      }

      Set<TableIdentifier> changedViews = Sets.newHashSet();
      for (ViewChange change : commit.viewChanges()) {
        Preconditions.checkArgument(
            changedViews.add(change.identifier()),
            "Cannot change view %s twice",
            change.identifier());
        stage(change, statements, written);
      }

      for (Map.Entry<TableIdentifier, ViewMetadata> created : commit.createdViews().entrySet()) {
        TableIdentifier identifier = created.getKey();
        String location = viewOps(identifier).writeTransactionMetadata(null, created.getValue());
        written.add(location);
        statements.createView(identifier, location);
      }
    } catch (RuntimeException e) {
      deleteQuietly(written);
      throw e;
    }

    if (!statements.isEmpty()) {
      run(statements, written, tableCommits);
      committed(commit, updated);
    }
  }

  /**
   * Adds {@code change} to {@code statements}, after writing the new metadata file of a table it
   * updates (its updates applied to the version read) to {@code written}. A dropped table's updates
   * are dropped with it; a change that changes nothing is not a condition.
   */
  private void stage(
      TableChange change,
      JdbcCatalogCommit statements,
      Map<TableIdentifier, TableMetadata[]> updated,
      List<String> written) {
    TableIdentifier identifier = change.identifier();
    TableMetadata base = change.base();
    String location = base.metadataFileLocation();
    if (change.dropped()) {
      statements.drop(identifier, location);
      return;
    }

    if (change.commit() != null) {
      TableMetadata.Builder builder = TableMetadata.buildFrom(base);
      change.commit().updates().forEach(update -> update.applyTo(builder));
      TableMetadata metadata = builder.build();
      if (!metadata.changes().isEmpty()) {
        Preconditions.checkArgument(
            location != null, "Cannot commit %s: no version of it read", identifier);
        String newLocation =
            new JdbcTableOperations(
                    connections, io, catalogName, identifier, catalogProperties, schemaVersion)
                .writeTransactionMetadata(base, metadata);
        written.add(newLocation);
        statements.update(identifier, location, newLocation);
        updated.put(identifier, new TableMetadata[] {base, metadata});
      }
    }

    TableIdentifier renamedTo = change.renamedTo();
    if (renamedTo != null && !renamedTo.equals(identifier)) {
      statements.rename(identifier, location, renamedTo);
    }
  }

  /**
   * Adds {@code change}, a view's, to {@code statements}, after writing the view's new metadata
   * file (its version staged on the one read) to {@code written}. A dropped view's updates are
   * dropped with it. Every change is conditioned on the view's metadata location as read.
   */
  private void stage(ViewChange change, JdbcCatalogCommit statements, List<String> written) {
    TableIdentifier identifier = change.identifier();
    ViewMetadata base = change.base();
    String location = base.metadataFileLocation();
    Preconditions.checkArgument(
        location != null, "Cannot commit view %s: no version of it read", identifier);
    if (change.dropped()) {
      statements.dropView(identifier, location);
      return;
    }

    statements.expectView(identifier, location);
    if (change.updated() != null) {
      String newLocation = viewOps(identifier).writeTransactionMetadata(base, change.updated());
      written.add(newLocation);
      statements.updateView(identifier, location, newLocation);
    }

    TableIdentifier renamedTo = change.renamedTo();
    if (renamedTo != null && !renamedTo.equals(identifier)) {
      statements.renameView(identifier, location, renamedTo);
    }
  }

  private JdbcViewOperations viewOps(TableIdentifier identifier) {
    return new JdbcViewOperations(connections, io, catalogName, identifier, catalogProperties);
  }

  /**
   * Runs {@code statements} in one database transaction. Returns if it committed, or if its
   * COMMIT's answer was lost and a table names a metadata file it wrote; otherwise deletes the
   * metadata files it wrote ({@code written}) and throws.
   */
  private void run(
      JdbcCatalogCommit statements,
      List<String> written,
      Map<TableIdentifier, TableCommit> tableCommits) {
    JdbcCatalogCommit.Failure failure;
    try {
      failure = connections.run(statements::run);
    } catch (SQLException e) {
      if (statements.unanswered() != null) {
        checkLanded(statements, e);
        return;
      }

      deleteQuietly(written);
      if (JdbcUtil.isConstraintViolation(e) || JdbcUtil.isRollback(e)) {
        throw new CommitFailedException(e, "Cannot commit transaction: %s", e.getMessage());
      }

      throw new UncheckedSQLException(e, "Failed to commit transaction");
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      if (statements.unanswered() != null) {
        throw new CommitStateUnknownException(e);
      }

      deleteQuietly(written);
      throw new UncheckedInterruptedException(e, "Interrupted during commit");
    }

    if (failure != null) {
      if (statements.unanswered() != null) {
        // a run before this one may have committed, which would fail this run's conditions
        checkLanded(statements, statements.unanswered());
      } else {
        deleteQuietly(written);
        throw failed(failure, tableCommits);
      }
    }
  }

  /**
   * Commits several tables' changes together, as {@link #commitTransaction(CatalogCommit)} commits
   * a {@link CatalogTransaction.IsolationLevel#SNAPSHOT} catalog transaction of table updates:
   * {@code reads} gives each table's metadata as the transaction read it, and each of {@code
   * commits} the updates it staged on that version. Each table's new metadata file is written
   * first; then one database transaction moves every table's metadata location from the one the
   * transaction read to the new one. All of them commit, or, if any table changed since the
   * transaction read it, none does, and the commit fails as a {@link CommitFailedException}, for
   * its caller to stage again. A table is checked by its whole version, its metadata location, as a
   * table commit is; the JDBC catalog does not retry a transaction, as a table commit's producer
   * does.
   *
   * @throws CommitStateUnknownException if the database's answer to the COMMIT was lost and no
   *     table names its new metadata file
   */
  public void commitTransaction(
      Map<TableIdentifier, TableMetadata> reads, List<TableCommit> commits) {
    ImmutableCatalogCommit.Builder commit =
        ImmutableCatalogCommit.builder().isolationLevel(CatalogTransaction.IsolationLevel.SNAPSHOT);
    for (TableCommit tableCommit : commits) {
      TableIdentifier identifier = tableCommit.identifier();
      TableMetadata base = reads.get(identifier);
      Preconditions.checkArgument(
          base != null && base.metadataFileLocation() != null,
          "Cannot commit %s: no version of it read",
          identifier);
      commit.addTableChanges(
          ImmutableTableChange.builder()
              .identifier(identifier)
              .base(base)
              .commit(tableCommit)
              .build());
    }

    commitTransaction(commit.build());
  }

  /** A namespace change as the catalog's rows hold it: a create also marks the namespace. */
  private static NamespaceChange namespaceChange(NamespaceChange change) {
    switch (change.kind()) {
      case CREATE:
        return NamespaceChange.create(
            change.namespace(),
            ImmutableMap.<String, String>builder()
                .putAll(change.properties())
                .put(NAMESPACE_EXISTS_PROPERTY, "true")
                .buildOrThrow());
      case SET_PROPERTIES:
        Preconditions.checkArgument(
            !change.properties().containsKey(NAMESPACE_EXISTS_PROPERTY),
            "Cannot set reserved property: %s",
            NAMESPACE_EXISTS_PROPERTY);
        return change;
      default:
        return change;
    }
  }

  /**
   * The failure of {@code failure}'s condition. Where a table changed and a requirement of its
   * commit fails against its current version, the exception says which.
   */
  private CommitFailedException failed(
      JdbcCatalogCommit.Failure failure, Map<TableIdentifier, TableCommit> tableCommits) {
    TableCommit tableCommit = failure.table() != null ? tableCommits.get(failure.table()) : null;
    if (tableCommit != null && !tableCommit.requirements().isEmpty()) {
      try {
        TableMetadata current = newTableOps(failure.table()).current();
        if (current != null) {
          for (UpdateRequirement requirement : tableCommit.requirements()) {
            requirement.validate(current);
          }
        }
      } catch (CommitFailedException e) {
        return new CommitFailedException(e, "%s: %s", failure.message(), e.getMessage());
      } catch (RuntimeException e) {
        LOG.debug(
            "Cannot check requirements of {} against its current version", failure.table(), e);
      }
    }

    return new CommitFailedException("%s", failure.message());
  }

  /**
   * Returns if a table names a metadata file only {@code statements} wrote, so that its commit
   * landed although its COMMIT's answer was lost; throws {@link CommitStateUnknownException}, with
   * {@code cause}, if none does or the tables cannot be read.
   */
  private void checkLanded(JdbcCatalogCommit statements, Exception cause) {
    try {
      for (Map.Entry<TableIdentifier, String> witness : statements.witnesses().entrySet()) {
        Map<String, String> row =
            JdbcUtil.loadTable(schemaVersion, connections, catalogName, witness.getKey());
        if (witness.getValue().equals(row.get(JdbcTableOperations.METADATA_LOCATION_PROP))) {
          LOG.info(
              "Committed catalog transaction although its COMMIT failed: {} names {}",
              witness.getKey(),
              witness.getValue(),
              cause);
          return;
        }
      }

      for (Map.Entry<TableIdentifier, String> witness : statements.viewWitnesses().entrySet()) {
        Map<String, String> row =
            JdbcUtil.loadView(schemaVersion, connections, catalogName, witness.getKey());
        if (witness.getValue().equals(row.get(JdbcTableOperations.METADATA_LOCATION_PROP))) {
          LOG.info(
              "Committed catalog transaction although its COMMIT failed: view {} names {}",
              witness.getKey(),
              witness.getValue(),
              cause);
          return;
        }
      }
    } catch (SQLException | RuntimeException e) {
      cause.addSuppressed(e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      cause.addSuppressed(e);
    }

    throw new CommitStateUnknownException(cause);
  }

  /**
   * After {@code commit} landed: deletes the metadata files its updates removed from tables'
   * metadata logs, purges the tables it dropped with purge, from their metadata as dropped, and
   * deletes the metadata of the views it dropped, as {@link #dropView} does.
   */
  private void committed(CatalogCommit commit, Map<TableIdentifier, TableMetadata[]> updated) {
    updated.values().forEach(m -> CatalogUtil.deleteRemovedMetadataFiles(io, m[0], m[1]));
    for (ViewChange change : commit.viewChanges()) {
      if (change.dropped()) {
        try {
          CatalogUtil.dropViewMetadata(io, change.base());
        } catch (RuntimeException e) {
          LOG.warn("Failed to delete the metadata of view {}", change.identifier(), e);
        }
      }
    }

    for (TableChange change : commit.tableChanges()) {
      if (change.dropped() && change.purge()) {
        try {
          CatalogUtil.dropTableData(io, change.base());
          LOG.info("Purged table {}, dropped by a catalog transaction", change.identifier());
        } catch (RuntimeException e) {
          // the drop committed: a purge that fails leaves files behind, as a failed delete does
          LOG.warn("Failed to purge table {}", change.identifier(), e);
        }
      }
    }
  }

  private void deleteQuietly(List<String> locations) {
    for (String location : locations) {
      try {
        io.deleteFile(location);
      } catch (RuntimeException e) {
        LOG.warn("Failed to delete metadata file {}", location, e);
      }
    }
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier tableIdentifier) {
    return new JdbcTableOperations(
        connections, io, catalogName, tableIdentifier, catalogProperties, schemaVersion);
  }

  @Override
  protected ViewOperations newViewOps(TableIdentifier viewIdentifier) {
    if (schemaVersion != JdbcUtil.SchemaVersion.V1) {
      throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
    }
    return new JdbcViewOperations(connections, io, catalogName, viewIdentifier, catalogProperties);
  }

  @Override
  protected String defaultWarehouseLocation(TableIdentifier table) {
    String tableLocation = LocationUtil.tableLocation(table, uniqueTableLocation);
    return SLASH.join(defaultNamespaceLocation(table.namespace()), tableLocation);
  }

  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    TableOperations ops = newTableOps(identifier);
    TableMetadata lastMetadata = null;
    if (purge) {
      try {
        lastMetadata = ops.current();
      } catch (NotFoundException e) {
        LOG.warn(
            "Failed to load table metadata for table: {}, continuing drop without purge",
            identifier,
            e);
      }
    }

    int deletedRecords =
        execute(
            (schemaVersion == JdbcUtil.SchemaVersion.V1)
                ? JdbcUtil.V1_DROP_TABLE_SQL
                : JdbcUtil.V0_DROP_TABLE_SQL,
            catalogName,
            JdbcUtil.namespaceToString(identifier.namespace()),
            identifier.name());

    if (deletedRecords == 0) {
      LOG.info("Skipping drop, table does not exist: {}", identifier);
      return false;
    }

    if (purge && lastMetadata != null) {
      CatalogUtil.dropTableData(ops.io(), lastMetadata);
    }

    LOG.info("Dropped table: {}", identifier);
    return true;
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    return fetch(
        row ->
            JdbcUtil.stringToTableIdentifier(
                row.getString(JdbcUtil.TABLE_NAMESPACE), row.getString(JdbcUtil.TABLE_NAME)),
        (schemaVersion == JdbcUtil.SchemaVersion.V1)
            ? JdbcUtil.V1_LIST_TABLE_SQL
            : JdbcUtil.V0_LIST_TABLE_SQL,
        catalogName,
        JdbcUtil.namespaceToString(namespace));
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    if (from.equals(to)) {
      return;
    }

    if (!tableExists(from)) {
      throw new NoSuchTableException("Table does not exist: %s", from);
    }

    if (!namespaceExists(to.namespace())) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", to.namespace());
    }

    if (schemaVersion == JdbcUtil.SchemaVersion.V1 && viewExists(to)) {
      throw new AlreadyExistsException("Cannot rename %s to %s. View already exists", from, to);
    }

    if (tableExists(to)) {
      throw new AlreadyExistsException("Table already exists: %s", to);
    }

    int updatedRecords =
        execute(
            err -> {
              if (JdbcUtil.isConstraintViolation(err)) {
                throw new AlreadyExistsException("Table already exists: %s", to);
              }
            },
            (schemaVersion == JdbcUtil.SchemaVersion.V1)
                ? JdbcUtil.V1_RENAME_TABLE_SQL
                : JdbcUtil.V0_RENAME_TABLE_SQL,
            JdbcUtil.namespaceToString(to.namespace()),
            to.name(),
            catalogName,
            JdbcUtil.namespaceToString(from.namespace()),
            from.name());

    if (updatedRecords == 1) {
      LOG.info("Renamed table from {}, to {}", from, to);
    } else if (updatedRecords == 0) {
      throw new NoSuchTableException("Table does not exist: %s", from);
    } else {
      LOG.warn(
          "Rename operation affected {} rows: the catalog table's primary key assumption has been violated",
          updatedRecords);
    }
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  public void setConf(Object conf) {
    this.conf = conf;
  }

  @Override
  public void createNamespace(Namespace namespace, Map<String, String> metadata) {
    if (namespaceExists(namespace)) {
      throw new AlreadyExistsException("Namespace already exists: %s", namespace);
    }

    Map<String, String> createMetadata;
    if (metadata == null || metadata.isEmpty()) {
      createMetadata = ImmutableMap.of(NAMESPACE_EXISTS_PROPERTY, "true");
    } else {
      createMetadata =
          ImmutableMap.<String, String>builder()
              .putAll(metadata)
              .put(NAMESPACE_EXISTS_PROPERTY, "true")
              .buildOrThrow();
    }

    try {
      insertProperties(namespace, createMetadata);
    } catch (UncheckedSQLException e) {
      // A concurrent create can pass the check above and insert first, so this insert then fails
      // on the primary key. Report that as the namespace already existing. A failure that leaves
      // unclear whether this insert committed, such as a connection lost after it ran, whose run
      // again by the pool then meets the row it inserted, is reported as it was.
      if (e.getCause() instanceof SQLException
          && JdbcUtil.isConstraintViolation((SQLException) e.getCause())
          && namespaceExists(namespace)) {
        throw new AlreadyExistsException(e, "Namespace already exists: %s", namespace);
      }

      throw e;
    }
  }

  @Override
  public List<Namespace> listNamespaces() {
    List<Namespace> namespaces = Lists.newArrayList();
    namespaces.addAll(
        fetch(
            row -> JdbcUtil.stringToNamespace(row.getString(JdbcUtil.TABLE_NAMESPACE)),
            JdbcUtil.LIST_ALL_NAMESPACES_SQL,
            catalogName));
    namespaces.addAll(
        fetch(
            row -> JdbcUtil.stringToNamespace(row.getString(JdbcUtil.NAMESPACE_NAME)),
            JdbcUtil.LIST_ALL_PROPERTY_NAMESPACES_SQL,
            catalogName));

    namespaces =
        namespaces.stream()
            // only get sub namespaces/children
            .filter(n -> n.levels().length >= 1)
            // only get sub namespaces/children
            .map(n -> Namespace.of(Arrays.stream(n.levels()).limit(1).toArray(String[]::new)))
            // remove duplicates
            .distinct()
            .collect(Collectors.toList());

    return namespaces;
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) throws NoSuchNamespaceException {
    if (namespace.isEmpty()) {
      return listNamespaces();
    }

    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    List<Namespace> namespaces = Lists.newArrayList();
    namespaces.addAll(
        fetch(
            row -> JdbcUtil.stringToNamespace(row.getString(JdbcUtil.TABLE_NAMESPACE)),
            JdbcUtil.LIST_NAMESPACES_SQL,
            catalogName,
            JdbcUtil.namespaceToString(namespace) + "%"));
    namespaces.addAll(
        fetch(
            row -> JdbcUtil.stringToNamespace(row.getString(JdbcUtil.NAMESPACE_NAME)),
            JdbcUtil.LIST_PROPERTY_NAMESPACES_SQL,
            catalogName,
            JdbcUtil.namespaceToString(namespace) + "%"));

    int subNamespaceLevelLength = namespace.levels().length + 1;
    namespaces =
        namespaces.stream()
            // exclude itself
            .filter(n -> !n.equals(namespace))
            // only get sub namespaces/children
            .filter(n -> n.levels().length >= subNamespaceLevelLength)
            // only get sub namespaces/children
            .map(
                n ->
                    Namespace.of(
                        Arrays.stream(n.levels())
                            .limit(subNamespaceLevelLength)
                            .toArray(String[]::new)))
            // remove duplicates
            .distinct()
            // exclude fuzzy matches when `namespace` contains `%` or `_`
            .filter(
                n -> {
                  for (int i = 0; i < namespace.levels().length; i++) {
                    if (!n.levels()[i].equals(namespace.levels()[i])) {
                      return false;
                    }
                  }
                  return true;
                })
            .collect(Collectors.toList());

    return namespaces;
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(Namespace namespace)
      throws NoSuchNamespaceException {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    Map<String, String> properties = Maps.newHashMap();
    properties.putAll(fetchProperties(namespace));
    if (!properties.containsKey("location")) {
      properties.put("location", defaultNamespaceLocation(namespace));
    }
    properties.remove(NAMESPACE_EXISTS_PROPERTY); // do not return reserved existence property

    return ImmutableMap.copyOf(properties);
  }

  private String defaultNamespaceLocation(Namespace namespace) {
    if (namespace.isEmpty()) {
      return warehouseLocation;
    } else {
      return SLASH.join(warehouseLocation, SLASH.join(namespace.levels()));
    }
  }

  @Override
  public boolean dropNamespace(Namespace namespace) throws NamespaceNotEmptyException {
    if (!namespaceExists(namespace)) {
      return false;
    }

    List<Namespace> childNamespaces = listNamespaces(namespace);
    if (childNamespaces != null && !childNamespaces.isEmpty()) {
      throw new NamespaceNotEmptyException(
          "Namespace %s is not empty. Contains %d child namespace(s).",
          namespace, childNamespaces.size());
    }

    List<TableIdentifier> tableIdentifiers = listTables(namespace);
    if (tableIdentifiers != null && !tableIdentifiers.isEmpty()) {
      throw new NamespaceNotEmptyException(
          "Namespace %s is not empty. Contains %d table(s).", namespace, tableIdentifiers.size());
    }

    if (schemaVersion != JdbcUtil.SchemaVersion.V0) {
      List<TableIdentifier> viewIdentifiers = listViews(namespace);
      if (viewIdentifiers != null && !viewIdentifiers.isEmpty()) {
        throw new NamespaceNotEmptyException(
            "Namespace %s is not empty. Contains %d view(s).", namespace, viewIdentifiers.size());
      }
    }

    int deletedRows =
        execute(
            JdbcUtil.DELETE_ALL_NAMESPACE_PROPERTIES_SQL,
            catalogName,
            JdbcUtil.namespaceToString(namespace));

    return deletedRows > 0;
  }

  @Override
  public boolean setProperties(Namespace namespace, Map<String, String> properties)
      throws NoSuchNamespaceException {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    Preconditions.checkNotNull(properties, "Invalid properties to set: null");

    if (properties.isEmpty()) {
      return false;
    }

    Preconditions.checkArgument(
        !properties.containsKey(NAMESPACE_EXISTS_PROPERTY),
        "Cannot set reserved property: %s",
        NAMESPACE_EXISTS_PROPERTY);

    // Another writer may insert or remove one of these keys between the read of the namespace's
    // properties and the statements that set them: the insert of a key it inserted fails on the
    // table's primary key, and the update of a key it removed matches no row. Both statements run
    // in one transaction, which is rolled back and tried again on a fresh read when either finds
    // the keys changed, so a set lands whole, or not at all.
    for (int attempt = 1; attempt <= SET_PROPERTIES_ATTEMPTS; attempt += 1) {
      Map<String, String> startingProperties = fetchProperties(namespace);
      Map<String, String> inserts = Maps.newHashMap();
      Map<String, String> updates = Maps.newHashMap();

      for (String key : properties.keySet()) {
        String value = properties.get(key);
        if (startingProperties.containsKey(key)) {
          updates.put(key, value);
        } else {
          inserts.put(key, value);
        }
      }

      if (writeProperties(namespace, inserts, updates)) {
        return true;
      }
    }

    throw new CommitFailedException(
        "Failed to set properties of namespace %s: other writers changed them %d times",
        namespace, SET_PROPERTIES_ATTEMPTS);
  }

  @Override
  public boolean removeProperties(Namespace namespace, Set<String> properties)
      throws NoSuchNamespaceException {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    Preconditions.checkNotNull(properties, "Invalid properties to remove: null");

    if (properties.isEmpty()) {
      return false;
    }

    return deleteProperties(namespace, properties);
  }

  @Override
  public void close() {
    if (closeableGroup != null) {
      try {
        closeableGroup.close();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public boolean namespaceExists(Namespace namespace) {
    return JdbcUtil.namespaceExists(catalogName, connections, namespace);
  }

  @Override
  public boolean dropView(TableIdentifier identifier) {
    if (schemaVersion != JdbcUtil.SchemaVersion.V1) {
      throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
    }

    JdbcViewOperations ops = (JdbcViewOperations) newViewOps(identifier);
    ViewMetadata lastViewMetadata = null;
    try {
      lastViewMetadata = ops.current();
    } catch (NotFoundException e) {
      LOG.warn("Failed to load view metadata for view: {}", identifier, e);
    }

    int deletedRecords =
        execute(
            JdbcUtil.DROP_VIEW_SQL,
            catalogName,
            JdbcUtil.namespaceToString(identifier.namespace()),
            identifier.name());

    if (deletedRecords == 0) {
      LOG.info("Skipping drop, view does not exist: {}", identifier);
      return false;
    }

    if (lastViewMetadata != null) {
      CatalogUtil.dropViewMetadata(ops.io(), lastViewMetadata);
    }

    LOG.info("Dropped view: {}", identifier);
    return true;
  }

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    if (schemaVersion != JdbcUtil.SchemaVersion.V1) {
      throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
    }

    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    return fetch(
        row ->
            JdbcUtil.stringToTableIdentifier(
                row.getString(JdbcUtil.TABLE_NAMESPACE), row.getString(JdbcUtil.TABLE_NAME)),
        JdbcUtil.LIST_VIEW_SQL,
        catalogName,
        JdbcUtil.namespaceToString(namespace));
  }

  @Override
  public void renameView(TableIdentifier from, TableIdentifier to) {
    if (schemaVersion != JdbcUtil.SchemaVersion.V1) {
      throw new UnsupportedOperationException(VIEW_WARNING_LOG_MESSAGE);
    }

    if (from.equals(to)) {
      return;
    }

    if (!namespaceExists(to.namespace())) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", to.namespace());
    }

    if (!viewExists(from)) {
      throw new NoSuchViewException("View does not exist");
    }

    if (tableExists(to)) {
      throw new AlreadyExistsException("Cannot rename %s to %s. Table already exists", from, to);
    }

    if (viewExists(to)) {
      throw new AlreadyExistsException("Cannot rename %s to %s. View already exists", from, to);
    }

    int updatedRecords =
        execute(
            err -> {
              if (JdbcUtil.isConstraintViolation(err)) {
                throw new AlreadyExistsException(
                    "Cannot rename %s to %s. View already exists", from, to);
              }
            },
            JdbcUtil.RENAME_VIEW_SQL,
            JdbcUtil.namespaceToString(to.namespace()),
            to.name(),
            catalogName,
            JdbcUtil.namespaceToString(from.namespace()),
            from.name());

    if (updatedRecords == 1) {
      LOG.info("Renamed view from {}, to {}", from, to);
    } else if (updatedRecords == 0) {
      throw new NoSuchViewException("View does not exist: %s", from);
    } else {
      LOG.warn(
          "Rename operation affected {} rows: the catalog view's primary key assumption has been violated",
          updatedRecords);
    }
  }

  @VisibleForTesting
  JdbcClientPool connectionPool() {
    return connections;
  }

  private int execute(String sql, String... args) {
    return execute(err -> {}, sql, args);
  }

  private int execute(Consumer<SQLException> sqlErrorHandler, String sql, String... args) {
    try {
      return connections.run(
          conn -> {
            try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
              for (int pos = 0; pos < args.length; pos += 1) {
                preparedStatement.setString(pos + 1, args[pos]);
              }

              return preparedStatement.executeUpdate();
            }
          });
    } catch (SQLException e) {
      sqlErrorHandler.accept(e);
      throw new UncheckedSQLException(e, "Failed to execute: %s", sql);
    } catch (InterruptedException e) {
      throw new UncheckedInterruptedException(e, "Interrupted in SQL command");
    }
  }

  @FunctionalInterface
  interface RowProducer<R> {
    R apply(ResultSet result) throws SQLException;
  }

  @SuppressWarnings("checkstyle:NestedTryDepth")
  private <R> List<R> fetch(RowProducer<R> toRow, String sql, String... args) {
    try {
      return connections.run(
          conn -> {
            List<R> result = Lists.newArrayList();

            try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
              for (int pos = 0; pos < args.length; pos += 1) {
                preparedStatement.setString(pos + 1, args[pos]);
              }

              try (ResultSet rs = preparedStatement.executeQuery()) {
                while (rs.next()) {
                  result.add(toRow.apply(rs));
                }
              }
            }

            return result;
          });
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Failed to execute query: %s", sql);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedInterruptedException(e, "Interrupted in SQL query");
    }
  }

  private Map<String, String> fetchProperties(Namespace namespace) {
    if (!namespaceExists(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }

    String namespaceName = JdbcUtil.namespaceToString(namespace);

    List<Map.Entry<String, String>> entries =
        fetch(
            row ->
                new AbstractMap.SimpleImmutableEntry<>(
                    row.getString(JdbcUtil.NAMESPACE_PROPERTY_KEY),
                    row.getString(JdbcUtil.NAMESPACE_PROPERTY_VALUE)),
            JdbcUtil.GET_ALL_NAMESPACE_PROPERTIES_SQL,
            catalogName,
            namespaceName);

    return ImmutableMap.<String, String>builder().putAll(entries).buildOrThrow();
  }

  private boolean insertProperties(Namespace namespace, Map<String, String> properties) {
    String[] args = insertPropertiesArgs(JdbcUtil.namespaceToString(namespace), properties);
    int insertedRecords = execute(JdbcUtil.insertPropertiesStatement(properties.size()), args);

    if (insertedRecords == properties.size()) {
      return true;
    }

    throw new IllegalStateException(
        String.format(
            Locale.ROOT,
            "Failed to insert: %d of %d succeeded",
            insertedRecords,
            properties.size()));
  }

  /**
   * Inserts and updates a namespace's properties in one transaction. Returns false, having rolled
   * it back, if another writer inserted one of the keys to insert, or removed one of the keys to
   * update, since they were read.
   */
  private boolean writeProperties(
      Namespace namespace, Map<String, String> inserts, Map<String, String> updates) {
    String namespaceName = JdbcUtil.namespaceToString(namespace);
    try {
      return connections.run(
          conn -> {
            boolean autoCommit = conn.getAutoCommit();
            boolean committed = false;
            conn.setAutoCommit(false);
            try {
              if (!inserts.isEmpty()) {
                int inserted =
                    executeUpdate(
                        conn,
                        JdbcUtil.insertPropertiesStatement(inserts.size()),
                        insertPropertiesArgs(namespaceName, inserts));
                if (inserted != inserts.size()) {
                  throw new IllegalStateException(
                      String.format(
                          Locale.ROOT,
                          "Failed to insert: %d of %d succeeded",
                          inserted,
                          inserts.size()));
                }
              }

              if (!updates.isEmpty()
                  && executeUpdate(
                          conn,
                          JdbcUtil.updatePropertiesStatement(updates.size()),
                          updatePropertiesArgs(namespaceName, updates))
                      != updates.size()) {
                return false;
              }

              conn.commit();
              committed = true;
              return true;
            } catch (SQLException e) {
              if (JdbcUtil.isConstraintViolation(e)) {
                return false;
              }

              throw e;
            } finally {
              if (!committed) {
                conn.rollback();
              }

              conn.setAutoCommit(autoCommit);
            }
          });
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Failed to set properties of namespace %s", namespace);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new UncheckedInterruptedException(e, "Interrupted in SQL command");
    }
  }

  private static int executeUpdate(Connection conn, String sql, String... args)
      throws SQLException {
    try (PreparedStatement preparedStatement = conn.prepareStatement(sql)) {
      for (int pos = 0; pos < args.length; pos += 1) {
        preparedStatement.setString(pos + 1, args[pos]);
      }

      return preparedStatement.executeUpdate();
    }
  }

  private String[] insertPropertiesArgs(String namespaceName, Map<String, String> properties) {
    return properties.entrySet().stream()
        .flatMap(entry -> Stream.of(catalogName, namespaceName, entry.getKey(), entry.getValue()))
        .toArray(String[]::new);
  }

  private String[] updatePropertiesArgs(String namespaceName, Map<String, String> properties) {
    Stream<String> caseArgs =
        properties.entrySet().stream()
            .flatMap(entry -> Stream.of(entry.getKey(), entry.getValue()));
    Stream<String> whereArgs =
        Stream.concat(Stream.of(catalogName, namespaceName), properties.keySet().stream());
    return Stream.concat(caseArgs, whereArgs).toArray(String[]::new);
  }

  private boolean deleteProperties(Namespace namespace, Set<String> properties) {
    String namespaceName = JdbcUtil.namespaceToString(namespace);
    String[] args =
        Stream.concat(Stream.of(catalogName, namespaceName), properties.stream())
            .toArray(String[]::new);

    return execute(JdbcUtil.deletePropertiesStatement(properties), args) > 0;
  }

  @Override
  protected Map<String, String> properties() {
    return catalogProperties == null ? ImmutableMap.of() : catalogProperties;
  }

  @Override
  public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
    return new ViewAwareTableBuilder(identifier, schema);
  }

  /**
   * The purpose of this class is to add view detection only when SchemaVersion.V1 schema is used
   * when replacing a table.
   */
  protected class ViewAwareTableBuilder extends BaseMetastoreCatalogTableBuilder {

    private final TableIdentifier identifier;

    public ViewAwareTableBuilder(TableIdentifier identifier, Schema schema) {
      super(identifier, schema);
      this.identifier = identifier;
    }

    @Override
    public Transaction replaceTransaction() {
      if (schemaVersion == JdbcUtil.SchemaVersion.V1 && viewExists(identifier)) {
        throw new AlreadyExistsException("View with same name already exists: %s", identifier);
      }

      return super.replaceTransaction();
    }
  }
}
