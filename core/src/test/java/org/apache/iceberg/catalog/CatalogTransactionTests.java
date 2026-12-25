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

import static org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SERIALIZABLE;
import static org.apache.iceberg.catalog.CatalogTransaction.IsolationLevel.SNAPSHOT;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.IncrementalScan;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsScan;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SupportsDistributedScanPlanning;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TestCatalogUtil;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.View;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public abstract class CatalogTransactionTests<
    C extends SupportsCatalogTransactions & SupportsNamespaces & Catalog> {

  @TempDir protected Path metadataDir;

  protected static final Schema SCHEMA =
      new Schema(
          required(3, "id", Types.IntegerType.get()), required(4, "data", Types.StringType.get()));

  // Partition spec used to create tables
  protected static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).bucket("data", 16).build();

  protected static final DataFile FILE_A =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-a.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=0") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  protected static final DataFile FILE_B =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-b.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=1") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  protected static final DataFile FILE_C =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-c.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=2") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  protected static final DataFile FILE_D =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-d.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=3") // easy way to set partition data for now
          .withRecordCount(1)
          .build();

  protected abstract C catalog();

  /**
   * Whether a transaction conflicts on any change to a table it writes since it first read the
   * table (a catalog that judges commits by the table's whole version), rather than only on the
   * changes that conflict with its own: those its commit's requirements name, or those after which
   * a retry of its updates would not commit the same. The cases that expect a failure whatever this
   * says race a real conflict, which every catalog must reject.
   */
  protected boolean conflictsOnTableVersions() {
    return false;
  }

  /**
   * Whether a transaction that changes a table's refs, schema or partition specs conflicts on any
   * change to the table since it first read it, as Iceberg's own table commits of those changes do,
   * rather than only on changes its commit's requirements name. True wherever {@link
   * #conflictsOnTableVersions()} is.
   */
  protected boolean conflictsOnTableVersionsForCommitOnceUpdates() {
    return conflictsOnTableVersions();
  }

  /** Whether the catalog commits SERIALIZABLE transactions (REST's protocol carries no reads). */
  protected boolean supportsSerializable() {
    return true;
  }

  /**
   * Whether the catalog commits a transaction's table creates, drops and renames and its namespace
   * changes (REST's protocol commits only table updates).
   */
  protected boolean supportsCatalogChanges() {
    return true;
  }

  /**
   * Whether a scan read is judged by the ref it read, so a change that leaves the ref alone (a
   * property change) does not fail it, rather than by the table's whole version.
   */
  protected boolean judgesScanReadsByRef() {
    return false;
  }

  /**
   * Whether a scan read is judged by its filter, so an append of rows outside it does not fail it.
   */
  protected boolean judgesScanReadsByFilter() {
    return false;
  }

  /**
   * Whether a namespace level may contain a dot, as {@code Namespace.of("a.b")}, apart from the
   * nested {@code Namespace.of("a", "b")} (JDBC stores both as {@code a.b}).
   */
  protected boolean supportsNamesWithDot() {
    return true;
  }

  /**
   * Whether the catalog has views (as a {@link ViewCatalog} that creates them): a transaction then
   * stages view changes as it stages tables' ({@link CatalogTransaction#asViewCatalog()}).
   */
  protected boolean supportsViews() {
    return catalog() instanceof ViewCatalog;
  }

  /** A transaction of {@code isolationLevel}, or a skipped test if the catalog lacks it. */
  protected CatalogTransaction begin(CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(isolationLevel == SERIALIZABLE && !supportsSerializable())
        .as("the catalog commits %s transactions", isolationLevel)
        .isFalse();
    return catalog().createTransaction(isolationLevel);
  }

  @Test
  public void testNulls() {
    assertThatThrownBy(() -> new BaseCatalogTransaction(null, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid origin catalog: null");

    assertThatThrownBy(() -> new BaseCatalogTransaction(catalog(), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid isolation level: null");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void catalogTransactionSupport(CatalogTransaction.IsolationLevel isolationLevel) {
    assertThatThrownBy(
            () -> new BaseCatalogTransaction(new TestCatalogUtil.TestCatalog(), isolationLevel))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Origin catalog does not support catalog transactions");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void multipleCommits(CatalogTransaction.IsolationLevel isolationLevel) {
    CatalogTransaction catalogTx = begin(isolationLevel);
    catalogTx.commitTransaction();
    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Transaction has already committed changes");
  }

  @Test
  public void invalidIsolationLevel() {
    assertThatThrownBy(() -> catalog().createTransaction(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid isolation level: null");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void catalogTxWithSingleOp(CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "tx-with-single-op");
    catalog().createNamespace(identifier.namespace());
    catalog().createTable(identifier, SCHEMA, SPEC);

    Table one = catalog().loadTable(identifier);
    TableMetadata base = ((BaseTable) one).operations().current();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog.loadTable(identifier).newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    assertThat(base).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(base.currentSnapshot()).isNull();

    catalogTransaction.commitTransaction();

    TableMetadata updated = ((BaseTable) one).operations().refresh();
    assertThat(base).isNotSameAs(updated);

    Snapshot snapshot = updated.currentSnapshot();
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void txAgainstMultipleTables(CatalogTransaction.IsolationLevel isolationLevel) {
    catalog().createNamespace(Namespace.of("ns"));

    List<String> tables = Arrays.asList("a", "b", "c");
    for (String tbl : tables) {
      catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    TableIdentifier third = TableIdentifier.of("ns", "c");
    Table one = catalog().loadTable(first);
    Table two = catalog().loadTable(second);
    Table three = catalog().loadTable(third);

    TableMetadata baseMetadataOne = ((BaseTable) one).operations().current();
    TableMetadata baseMetadataTwo = ((BaseTable) two).operations().current();
    TableMetadata baseMetadataThree = ((BaseTable) three).operations().current();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();

    txCatalog.loadTable(first).newFastAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());

    txCatalog.loadTable(second).newDelete().deleteFile(FILE_C).commit();
    txCatalog.loadTable(second).newFastAppend().appendFile(FILE_B).appendFile(FILE_C).commit();
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());

    txCatalog.loadTable(third).newDelete().deleteFile(FILE_A).commit();
    txCatalog.loadTable(third).newAppend().appendFile(FILE_D).commit();

    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());
    assertThat(baseMetadataThree).isSameAs(((BaseTable) three).operations().refresh());

    for (String tbl : tables) {
      TableMetadata current =
          ((BaseTable) catalog().loadTable(TableIdentifier.of("ns", tbl))).operations().refresh();
      assertThat(current.snapshots()).isEmpty();
    }

    catalogTransaction.commitTransaction();

    for (String tbl : tables) {
      TableMetadata current =
          ((BaseTable) catalog().loadTable(TableIdentifier.of("ns", tbl))).operations().refresh();
      assertThat(current.snapshots()).hasSizeGreaterThanOrEqualTo(1);
    }

    one = catalog().loadTable(first);
    two = catalog().loadTable(second);
    three = catalog().loadTable(third);
    assertThat(one.currentSnapshot().allManifests(one.io())).hasSize(1);
    assertThat(two.currentSnapshot().allManifests(two.io())).hasSize(1);
    assertThat(three.currentSnapshot().allManifests(three.io())).hasSize(1);

    assertThat(one.currentSnapshot().addedDataFiles(one.io())).hasSize(2);
    assertThat(two.currentSnapshot().addedDataFiles(two.io())).hasSize(2);
    assertThat(three.currentSnapshot().addedDataFiles(three.io())).hasSize(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void txAgainstMultipleTablesLastOneSchemaConflict(
      CatalogTransaction.IsolationLevel isolationLevel) {
    catalog().createNamespace(Namespace.of("ns"));

    for (String tbl : Arrays.asList("a", "b", "c")) {
      catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    TableIdentifier third = TableIdentifier.of("ns", "c");
    Table one = catalog().loadTable(first);
    Table two = catalog().loadTable(second);
    Table three = catalog().loadTable(third);

    TableMetadata baseMetadataOne = ((BaseTable) one).operations().current();
    TableMetadata baseMetadataTwo = ((BaseTable) two).operations().current();
    TableMetadata baseMetadataThree = ((BaseTable) three).operations().current();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog.loadTable(first).newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());

    txCatalog.loadTable(second).newFastAppend().appendFile(FILE_B).appendFile(FILE_C).commit();
    txCatalog.loadTable(second).newDelete().deleteFile(FILE_C).commit();
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());

    txCatalog.loadTable(third).newDelete().deleteFile(FILE_A).commit();
    txCatalog.loadTable(third).newAppend().appendFile(FILE_D).commit();

    txCatalog.loadTable(third).updateSchema().renameColumn("data", "new-column").commit();

    assertThat(baseMetadataThree).isSameAs(((BaseTable) three).operations().refresh());

    // delete the colum we're trying to rename in the catalog TX
    three.updateSchema().deleteColumn("data").commit();

    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());
    assertThat(baseMetadataThree).isNotSameAs(((BaseTable) three).operations().refresh());
    assertThat(((BaseTable) three).operations().refresh().schema().findField("data")).isNull();

    // a load is not a read: under either isolation level the TX fails on its own schema update
    assertThatThrownBy(catalogTransaction::commitTransaction)
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: current schema changed: expected id 0 != 1");

    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());
    assertThat(baseMetadataThree).isNotSameAs(((BaseTable) three).operations().refresh());
    assertThat(((BaseTable) three).operations().refresh().schema().findField("new-column"))
        .isNull();
    assertThat(((BaseTable) three).operations().refresh().schema().findField("data")).isNull();
    assertThat(((BaseTable) three).operations().refresh().schema().columns()).hasSize(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void txAgainstMultipleTablesLastOneFails(
      CatalogTransaction.IsolationLevel isolationLevel) {
    catalog().createNamespace(Namespace.of("ns"));

    for (String tbl : Arrays.asList("a", "b", "c")) {
      catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    TableIdentifier third = TableIdentifier.of("ns", "c");
    Table one = catalog().loadTable(first);
    Table two = catalog().loadTable(second);
    Table three = catalog().loadTable(third);

    TableMetadata baseMetadataOne = ((BaseTable) one).operations().current();
    TableMetadata baseMetadataTwo = ((BaseTable) two).operations().current();
    TableMetadata baseMetadataThree = ((BaseTable) three).operations().current();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog.loadTable(first).newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());

    txCatalog.loadTable(second).newFastAppend().appendFile(FILE_B).appendFile(FILE_C).commit();
    txCatalog.loadTable(second).newDelete().deleteFile(FILE_C).commit();
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());

    txCatalog.loadTable(third).newDelete().deleteFile(FILE_A).commit();
    txCatalog.loadTable(third).newAppend().appendFile(FILE_D).commit();

    assertThat(baseMetadataThree).isSameAs(((BaseTable) three).operations().refresh());

    // perform updates outside the catalog TX
    three.newAppend().appendFile(FILE_A).appendFile(FILE_D).commit();
    Snapshot snapshot = ((BaseTable) three).operations().refresh().currentSnapshot();
    assertThat(snapshot).isNotNull();
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");

    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());
    assertThat(baseMetadataThree).isNotSameAs(((BaseTable) three).operations().refresh());

    // the TX deletes FILE_A, which the change outside it added: a retry of the delete would
    // remove it, so the TX cannot commit as staged, under either isolation level
    assertThatThrownBy(catalogTransaction::commitTransaction)
        .isInstanceOf(CommitFailedException.class);

    // the third update in the catalog TX fails, so we need to make sure that all changes from the
    // catalog TX are rolled back
    assertThat(baseMetadataOne).isSameAs(((BaseTable) one).operations().refresh());
    assertThat(baseMetadataTwo).isSameAs(((BaseTable) two).operations().refresh());
    assertThat(baseMetadataThree).isNotSameAs(((BaseTable) three).operations().refresh());

    assertThat(((BaseTable) one).operations().refresh().currentSnapshot()).isNull();
    assertThat(((BaseTable) two).operations().refresh().currentSnapshot()).isNull();
    assertThat(((BaseTable) three).operations().refresh().currentSnapshot()).isEqualTo(snapshot);
  }

  /**
   * A transaction's statistics and partition statistics commit with it, as its other updates do:
   * nothing it staged is in the table until it commits.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void statisticsCommitWithTheTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "statistics-in-tx");
    catalog().createNamespace(identifier.namespace());
    catalog().createTable(identifier, SCHEMA, SPEC);
    catalog().loadTable(identifier).newFastAppend().appendFile(FILE_A).commit();
    TableMetadata base = ((BaseTable) catalog().loadTable(identifier)).operations().current();
    long snapshotId = base.currentSnapshot().snapshotId();

    CatalogTransaction catalogTx = begin(isolationLevel);
    Table txTable = catalogTx.asCatalog().loadTable(identifier);
    txTable
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(snapshotId)
                .path(metadataDir.resolve("partition-stats.parquet").toString())
                .fileSizeInBytes(42L)
                .build())
        .commit();
    txTable
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(
                snapshotId, metadataDir.resolve("stats.puffin").toString(), 42L, 0L, List.of()))
        .commit();

    TableMetadata before = ((BaseTable) catalog().loadTable(identifier)).operations().current();
    assertThat(before.metadataFileLocation()).isEqualTo(base.metadataFileLocation());
    assertThat(before.partitionStatisticsFiles()).isEmpty();
    assertThat(before.statisticsFiles()).isEmpty();

    catalogTx.commitTransaction();

    Table committed = catalog().loadTable(identifier);
    assertThat(committed.partitionStatisticsFiles())
        .singleElement()
        .satisfies(file -> assertThat(file.snapshotId()).isEqualTo(snapshotId));
    assertThat(committed.statisticsFiles())
        .singleElement()
        .satisfies(file -> assertThat(file.snapshotId()).isEqualTo(snapshotId));
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void schemaUpdateVisibility(CatalogTransaction.IsolationLevel isolationLevel) {
    Namespace namespace = Namespace.of("test");
    TableIdentifier identifier = TableIdentifier.of(namespace, "table");

    catalog().createNamespace(namespace);
    catalog().createTable(identifier, SCHEMA);
    assertThat(catalog().tableExists(identifier)).isTrue();

    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();

    String column = "new_col";

    assertThat(txCatalog.loadTable(identifier).schema().findField(column)).isNull();
    txCatalog
        .loadTable(identifier)
        .updateSchema()
        .addColumn(column, Types.BooleanType.get())
        .commit();

    // changes inside the catalog TX should be visible
    assertThat(txCatalog.loadTable(identifier).schema().findField(column)).isNotNull();

    // changes outside the catalog TX should not be visible
    assertThat(catalog().loadTable(identifier).schema().findField(column)).isNull();

    catalogTx.commitTransaction();

    assertThat(catalog().loadTable(identifier).schema().findField(column)).isNotNull();
    assertThat(txCatalog.loadTable(identifier).schema().findField(column)).isNotNull();
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void readTableAfterLoadTableInsideTx(CatalogTransaction.IsolationLevel isolationLevel) {
    catalog().createNamespace(Namespace.of("ns"));

    for (String tbl : Arrays.asList("a", "b")) {
      catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    Table two = catalog().loadTable(second);

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog.loadTable(first).newAppend().appendFile(FILE_A).appendFile(FILE_D).commit();
    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().planFiles())).isEqualTo(2);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().planFiles())).isEqualTo(0);

    two.newFastAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    // this should not be allowed with SERIALIZABLE after the table has been already scanned
    // within the catalog TX, but is allowed with SNAPSHOT
    // catalog TX should still the version of the table it initially read (with 0 files)
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().planFiles())).isEqualTo(0);

    switch (isolationLevel) {
      case SERIALIZABLE:
        assertThatThrownBy(catalogTransaction::commitTransaction)
            .isInstanceOf(CommitFailedException.class);

        assertThat(Iterables.size(catalog().loadTable(first).newScan().planFiles())).isEqualTo(0);
        assertThat(Iterables.size(catalog().loadTable(second).newScan().planFiles())).isEqualTo(3);
        break;
      case SNAPSHOT:
        catalogTransaction.commitTransaction();

        assertThat(Iterables.size(catalog().loadTable(first).newScan().planFiles())).isEqualTo(2);
        assertThat(Iterables.size(catalog().loadTable(second).newScan().planFiles())).isEqualTo(3);
        break;
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void writeToTableChangedSinceReadInsideTx(
      CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "table");
    catalog().createNamespace(identifier.namespace());
    catalog()
        .buildTable(identifier, SCHEMA)
        .withPartitionSpec(SPEC)
        .create()
        .newFastAppend()
        .appendFile(FILE_A)
        .commit();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    // the TX reads the table, which then changes outside it
    assertThat(Iterables.size(txCatalog.loadTable(identifier).newScan().planFiles())).isEqualTo(1);
    catalog().loadTable(identifier).newDelete().deleteFile(FILE_A).commit();

    // the TX rewrites a file the change outside it deleted: a real conflict, which a retry of the
    // rewrite would fail too, under either isolation level
    txCatalog.loadTable(identifier).newRewrite().deleteFile(FILE_A).addFile(FILE_B).commit();
    assertThatThrownBy(catalogTransaction::commitTransaction)
        .isInstanceOfAny(CommitFailedException.class, ValidationException.class);

    assertThat(Iterables.size(catalog().loadTable(identifier).newScan().planFiles())).isEqualTo(0);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void propertyChangeToTableWrittenInsideTx(
      CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "table");
    catalog().createNamespace(identifier.namespace());
    catalog().buildTable(identifier, SCHEMA).withPartitionSpec(SPEC).create();
    catalog().loadTable(identifier).newFastAppend().appendFile(FILE_A).commit();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog.loadTable(identifier).newFastAppend().appendFile(FILE_B).commit();

    // a change outside the TX that no requirement of its append names
    catalog().loadTable(identifier).updateProperties().set("k", "v").commit();

    if (conflictsOnTableVersions()) {
      assertThatThrownBy(catalogTransaction::commitTransaction)
          .isInstanceOf(CommitFailedException.class);
      assertThat(Iterables.size(catalog().loadTable(identifier).newScan().planFiles()))
          .isEqualTo(1);
    } else {
      catalogTransaction.commitTransaction();
      assertThat(Iterables.size(catalog().loadTable(identifier).newScan().planFiles()))
          .isEqualTo(2);
    }

    assertThat(catalog().loadTable(identifier).properties()).containsEntry("k", "v");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void concurrentTx(CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "tbl");
    catalog().createNamespace(identifier.namespace());
    catalog().createTable(identifier, SCHEMA);
    Table one = catalog().loadTable(identifier);

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();

    // perform updates outside catalog TX but before table has been read inside the catalog TX
    one.newAppend().appendFile(FILE_A).appendFile(FILE_D).commit();

    Snapshot snapshot = ((BaseTable) one).operations().refresh().currentSnapshot();
    assertThat(snapshot).isNotNull();
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP)).isEqualTo("2");

    // this should not fail with any isolation level
    txCatalog.loadTable(identifier).newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    catalogTransaction.commitTransaction();

    snapshot = ((BaseTable) one).operations().refresh().currentSnapshot();
    assertThat(snapshot).isNotNull();
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");
    assertThat(snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP)).isEqualTo("4");
  }

  @Test
  public void readOnlyTxWithSerializableFailsWhenItsReadsChanged() {
    catalog().createNamespace(Namespace.of("ns"));

    for (String tbl : Arrays.asList("a", "b")) {
      catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    Table one = catalog().loadTable(first);
    Table two = catalog().loadTable(second);

    CatalogTransaction catalogTransaction = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTransaction.asCatalog();

    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().planFiles())).isEqualTo(0);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().planFiles())).isEqualTo(0);

    // changes happen outside the catalog TX
    one.newFastAppend().appendFile(FILE_A).appendFile(FILE_D).commit();
    two.newFastAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    // catalog TX should still the version of the table it initially read (with 0 files)
    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().planFiles())).isEqualTo(0);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().planFiles())).isEqualTo(0);

    // a read-only TX is checked at its commit too: the tables it read at different times need not
    // have been the same at any one moment
    assertThatThrownBy(catalogTransaction::commitTransaction)
        .isInstanceOf(CommitFailedException.class);

    assertThat(Iterables.size(catalog().loadTable(first).newScan().planFiles())).isEqualTo(2);
    assertThat(Iterables.size(catalog().loadTable(second).newScan().planFiles())).isEqualTo(3);
  }

  @Test
  public void readOnlyTxWithSerializableOnBranchFailsWhenItsReadsChanged() {
    catalog().createNamespace(Namespace.of("ns"));

    String branch = "branch";
    for (String tbl : Arrays.asList("a", "b")) {
      Table table = catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
      table.newFastAppend().appendFile(FILE_A).commit();
      table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    Table one = catalog().loadTable(first);
    Table two = catalog().loadTable(second);

    CatalogTransaction catalogTransaction = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTransaction.asCatalog();

    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);

    // changes happen outside the catalog TX
    one.newFastAppend().appendFile(FILE_A).appendFile(FILE_D).toBranch(branch).commit();
    two.newFastAppend()
        .appendFile(FILE_B)
        .appendFile(FILE_C)
        .appendFile(FILE_D)
        .toBranch(branch)
        .commit();

    // catalog TX should still the version of the table it initially read (with 0 files)
    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);

    assertThatThrownBy(catalogTransaction::commitTransaction)
        .isInstanceOf(CommitFailedException.class);

    assertThat(Iterables.size(catalog().loadTable(first).newScan().useRef(branch).planFiles()))
        .isEqualTo(3);
    assertThat(Iterables.size(catalog().loadTable(second).newScan().useRef(branch).planFiles()))
        .isEqualTo(4);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void concurrentTxOnBranch(CatalogTransaction.IsolationLevel isolationLevel) {
    String branch = "branch";
    TableIdentifier identifier = TableIdentifier.of("ns", "tbl");

    catalog().createNamespace(identifier.namespace());

    Table one = catalog().createTable(identifier, SCHEMA);
    one.newFastAppend().appendFile(FILE_A).commit();
    one.manageSnapshots().createBranch(branch, one.currentSnapshot().snapshotId()).commit();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();

    // perform updates outside catalog TX but before table has been read inside the catalog TX
    one.newAppend().appendFile(FILE_C).appendFile(FILE_D).toBranch(branch).commit();

    TableMetadata metadata = ((BaseTable) one).operations().refresh();
    Snapshot snapshotOnBranch = metadata.snapshot(metadata.ref(branch).snapshotId());
    assertThat(snapshotOnBranch).isNotNull();
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP))
        .isEqualTo("3");

    // this should not fail with any isolation level
    txCatalog
        .loadTable(identifier)
        .newAppend()
        .appendFile(FILE_A)
        .appendFile(FILE_B)
        .toBranch(branch)
        .commit();

    catalogTransaction.commitTransaction();

    metadata = ((BaseTable) one).operations().refresh();
    snapshotOnBranch = metadata.snapshot(metadata.ref(branch).snapshotId());
    assertThat(snapshotOnBranch).isNotNull();
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.ADDED_FILES_PROP)).isEqualTo("2");
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.ADDED_RECORDS_PROP)).isEqualTo("2");
    assertThat(snapshotOnBranch.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP))
        .isEqualTo("5");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void readTableAfterLoadTableInsideTxOnBranch(
      CatalogTransaction.IsolationLevel isolationLevel) {
    catalog().createNamespace(Namespace.of("ns"));
    String branch = "branch";
    for (String tbl : Arrays.asList("a", "b")) {
      Table table = catalog().createTable(TableIdentifier.of("ns", tbl), SCHEMA);
      table.newFastAppend().appendFile(FILE_A).commit();
      table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
    }

    TableIdentifier first = TableIdentifier.of("ns", "a");
    TableIdentifier second = TableIdentifier.of("ns", "b");
    Table two = catalog().loadTable(second);

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();

    txCatalog.loadTable(first).newAppend().appendFile(FILE_D).toBranch(branch).commit();
    assertThat(Iterables.size(txCatalog.loadTable(first).newScan().useRef(branch).planFiles()))
        .isEqualTo(2);
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);

    two.newFastAppend().appendFile(FILE_B).toBranch(branch).commit();

    // this should not be allowed with SERIALIZABLE after the table has been already read
    // within the catalog TX, but is allowed with SNAPSHOT
    // catalog TX should still the version of the table it initially read (with 1 file)
    assertThat(Iterables.size(txCatalog.loadTable(second).newScan().useRef(branch).planFiles()))
        .isEqualTo(1);

    switch (isolationLevel) {
      case SERIALIZABLE:
        // the TX scanned branch of ns.b, which changed since; its own append to branch of ns.a,
        // which it also scanned, is not a conflict
        assertThatThrownBy(catalogTransaction::commitTransaction)
            .isInstanceOf(CommitFailedException.class);

        assertThat(Iterables.size(catalog().loadTable(first).newScan().useRef(branch).planFiles()))
            .isEqualTo(1);
        assertThat(Iterables.size(catalog().loadTable(second).newScan().useRef(branch).planFiles()))
            .isEqualTo(2);
        break;
      case SNAPSHOT:
        catalogTransaction.commitTransaction();

        assertThat(Iterables.size(catalog().loadTable(first).newScan().useRef(branch).planFiles()))
            .isEqualTo(2);
        assertThat(Iterables.size(catalog().loadTable(second).newScan().useRef(branch).planFiles()))
            .isEqualTo(2);
        break;
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void txAgainstDifferentBranchesWithSerializable(
      CatalogTransaction.IsolationLevel isolationLevel) {
    TableIdentifier identifier = TableIdentifier.of("ns", "table");
    catalog().createNamespace(identifier.namespace());
    // TODO: use format-version 1 here due to an issue with REST + concurrent table replace
    // => Cannot add snapshot with sequence number 2 older than last sequence number 2
    catalog()
        .createTable(
            identifier,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of("format-version", "1"));
    String branchA = "branchA";
    String branchB = "branchB";

    Table table = catalog().loadTable(identifier);
    table.newFastAppend().appendFile(FILE_A).commit();
    table.manageSnapshots().createBranch(branchA, table.currentSnapshot().snapshotId()).commit();

    CatalogTransaction catalogTransaction = begin(isolationLevel);
    Catalog txCatalog = catalogTransaction.asCatalog();
    txCatalog
        .loadTable(identifier)
        .manageSnapshots()
        .createBranch(branchB, table.currentSnapshot().snapshotId())
        .commit();
    txCatalog.loadTable(identifier).newFastAppend().appendFile(FILE_D).toBranch(branchB).commit();

    table.newFastAppend().appendFile(FILE_B).appendFile(FILE_C).toBranch(branchA).commit();

    if (conflictsOnTableVersionsForCommitOnceUpdates()) {
      // the commit to branch A changed the table whose branch B the transaction creates
      assertThatThrownBy(catalogTransaction::commitTransaction)
          .isInstanceOf(CommitFailedException.class);
      assertThat(catalog().loadTable(identifier).refs()).doesNotContainKey(branchB);
      return;
    }

    catalogTransaction.commitTransaction();

    assertThat(
            Iterables.size(catalog().loadTable(identifier).newScan().useRef(branchA).planFiles()))
        .isEqualTo(3);

    assertThat(
            Iterables.size(catalog().loadTable(identifier).newScan().useRef(branchB).planFiles()))
        .isEqualTo(2);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void tablesWhoseNamesRepeatTheCatalogsOrEachOthers(
      CatalogTransaction.IsolationLevel isolationLevel) {
    // A table's name is the catalog's name and the table's identifier, joined by dots: these
    // names repeat the catalog's name, or are each other's. A transaction knows its tables by
    // their identifiers.
    List<TableIdentifier> identifiers =
        Lists.newArrayList(
            TableIdentifier.of(Namespace.of(catalog().name()), "t"),
            TableIdentifier.of(Namespace.of("x" + catalog().name()), "t"),
            TableIdentifier.of(Namespace.of("a.b"), "t"),
            TableIdentifier.of(Namespace.of("a", "b"), "t"));
    if (!supportsNamesWithDot()) {
      identifiers.remove(TableIdentifier.of(Namespace.of("a.b"), "t"));
    }

    List<DataFile> files = Arrays.asList(FILE_A, FILE_B, FILE_C, FILE_D);
    for (TableIdentifier identifier : identifiers) {
      String[] levels = identifier.namespace().levels();
      for (int length = 1; length <= levels.length; length++) {
        Namespace namespace = Namespace.of(Arrays.copyOf(levels, length));
        if (!catalog().namespaceExists(namespace)) {
          catalog().createNamespace(namespace);
        }
      }
      catalog().createTable(identifier, SCHEMA, SPEC);
    }

    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    for (int i = 0; i < identifiers.size(); i++) {
      txCatalog.loadTable(identifiers.get(i)).newFastAppend().appendFile(files.get(i)).commit();
    }
    for (TableIdentifier identifier : identifiers) {
      assertThat(txCatalog.loadTable(identifier).currentSnapshot())
          .as("%s", identifier)
          .isNotNull();
    }
    catalogTx.commitTransaction();

    for (int i = 0; i < identifiers.size(); i++) {
      Table table = catalog().loadTable(identifiers.get(i));
      assertThat(table.snapshots()).as("%s", identifiers.get(i)).hasSize(1);
      assertThat(table.currentSnapshot().addedDataFiles(table.io()))
          .extracting(DataFile::location)
          .containsExactly(files.get(i).location());
    }
  }

  /** Tables ns.a and ns.b, partitioned by identity on id, each with a file in partition id=1. */
  private void createIdentityTables() {
    catalog().createNamespace(Namespace.of("ns"));
    for (String tbl : Arrays.asList("a", "b")) {
      catalog()
          .buildTable(TableIdentifier.of("ns", tbl), SCHEMA)
          .withPartitionSpec(ID_SPEC)
          .create()
          .newFastAppend()
          .appendFile(idFile(tbl + "-1", 1))
          .commit();
    }
  }

  private static final PartitionSpec ID_SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("id").build();

  private static DataFile idFile(String name, int id) {
    return DataFiles.builder(ID_SPEC)
        .withPath("/path/to/data-" + name + ".parquet")
        .withFileSizeInBytes(10)
        .withPartitionPath("id=" + id)
        .withRecordCount(1)
        .build();
  }

  private static final TableIdentifier A = TableIdentifier.of("ns", "a");
  private static final TableIdentifier B = TableIdentifier.of("ns", "b");

  private int snapshots(TableIdentifier identifier) {
    return Iterables.size(catalog().loadTable(identifier).snapshots());
  }

  @Test
  public void aLoadIsNotARead() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    // the TX loads ns.b and looks at it, but scans nothing of it
    assertThat(txCatalog.loadTable(B).currentSnapshot()).isNotNull();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  @Test
  public void aScanOfAFixedSnapshotIsNotARead() {
    createIdentityTables();
    long first = catalog().loadTable(B).currentSnapshot().snapshotId();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newScan().useSnapshot(first).planFiles()).hasSize(1);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  @Test
  public void aScanReadFailsOnRowsItRead() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newScan().filter(Expressions.equal("id", 1)).planFiles())
        .hasSize(1);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // rows the TX's scan would have read
    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
    // a transaction that failed does not commit later, with or without what it staged
    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Transaction failed to commit");
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @Test
  public void aScanReadOfOtherRows() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newScan().filter(Expressions.equal("id", 1)).planFiles())
        .hasSize(1);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // rows outside the TX's scan
    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 2)).commit();

    if (judgesScanReadsByFilter()) {
      catalogTx.commitTransaction();
      assertThat(snapshots(A)).isEqualTo(2);
    } else {
      assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @Test
  public void aScanReadAndAChangeThatLeavesItsRefAlone() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newScan().planFiles()).hasSize(1);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).updateProperties().set("k", "v").commit();

    if (judgesScanReadsByRef()) {
      catalogTx.commitTransaction();
      assertThat(snapshots(A)).isEqualTo(2);
    } else {
      assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @Test
  public void aDeclaredReadFailsOnAnyChange() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    catalogTx.declareRead(B);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).updateProperties().set("k", "v").commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @Test
  public void aScanOfTheTransactionsOwnWritesIsNotAConflict() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 1)).commit();
    assertThat(txCatalog.loadTable(A).newScan().planFiles()).hasSize(2);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-3", 2)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(3);
  }

  /**
   * A table the transaction loaded before writing to it reads what the transaction staged since, as
   * a load after the write does and as an Iceberg transaction's table does: its current snapshot is
   * the staged one, a scan plans the transaction's own files, and an overwrite validated from the
   * snapshot the table reads finds no conflict in them.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aTableLoadedBeforeTheTransactionWroteToItReadsTheWrites(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Table loaded = catalogTx.asCatalog().loadTable(A);
    loaded.newFastAppend().appendFile(idFile("a-2", 2)).commit();

    assertThat(loaded.currentSnapshot().snapshotId())
        .isEqualTo(catalogTx.asCatalog().loadTable(A).currentSnapshot().snapshotId());
    assertThat(loaded.snapshots()).hasSize(2);
    assertThat(loaded.newScan().planFiles()).hasSize(2);

    loaded
        .newOverwrite()
        .overwriteByRowFilter(Expressions.equal("id", 2))
        .addFile(idFile("a-3", 2))
        .validateFromSnapshot(loaded.currentSnapshot().snapshotId())
        .conflictDetectionFilter(Expressions.equal("id", 2))
        .validateNoConflictingData()
        .commit();
    catalogTx.commitTransaction();

    assertThat(snapshots(A)).isEqualTo(3);
    assertThat(catalog().loadTable(A).newScan().planFiles())
        .extracting(task -> task.file().location())
        .containsExactlyInAnyOrder("/path/to/data-a-1.parquet", "/path/to/data-a-3.parquet");
  }

  @Test
  public void readOnlyTxWithSerializableCommitsWhenItsReadsHold() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(A).newScan().planFiles()).hasSize(1);
    assertThat(txCatalog.loadTable(B).newScan().planFiles()).hasSize(1);

    catalogTx.commitTransaction();
  }

  /**
   * Loads {@code table}'s metadata table of {@code type} through {@code txCatalog} and plans a scan
   * of it, as an engine reading it would.
   */
  private static void scanMetadataTable(
      Catalog txCatalog, TableIdentifier table, MetadataTableType type) {
    TableIdentifier identifier =
        TableIdentifier.of(
            Namespace.of(table.namespace().level(0), table.name()),
            type.name().toLowerCase(Locale.ROOT));
    Table metadataTable = txCatalog.loadTable(identifier);
    assertThat(metadataTable).isInstanceOf(BaseMetadataTable.class);
    assertThat(Iterables.size(metadataTable.newBatchScan().planFiles())).isNotNegative();
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"SNAPSHOTS", "FILES", "ENTRIES", "MANIFESTS", "PARTITIONS", "POSITION_DELETES"})
  public void aMetadataTableScanIsAReadOfTheWholeTable(MetadataTableType type) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    scanMetadataTable(txCatalog, B, type);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // a change to none of the table's rows
    catalog().loadTable(B).updateProperties().set("k", "v").commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"SNAPSHOTS", "FILES", "ENTRIES", "MANIFESTS", "PARTITIONS", "POSITION_DELETES"})
  public void aMetadataTableScanHoldsWhileItsTableIsUnchanged(MetadataTableType type) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    scanMetadataTable(txCatalog, B, type);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  // metadata tables whose scans read the table's manifest lists and manifests, not its metadata
  // file (which REST's test server keeps in its memory)
  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "MANIFESTS", "POSITION_DELETES"})
  public void aSnapshotTransactionRecordsNoMetadataTableScan(MetadataTableType type) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SNAPSHOT);
    Catalog txCatalog = catalogTx.asCatalog();
    scanMetadataTable(txCatalog, B, type);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  @Test
  public void aMetadataTableOfATableTheTransactionDroppedDoesNotLoad() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SNAPSHOT);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.dropTable(B, false)).isTrue();

    assertThatThrownBy(() -> scanMetadataTable(txCatalog, B, MetadataTableType.FILES))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessage("Table does not exist: ns.b.files");
  }

  /**
   * Partition statistics are read from the table's metadata, which another writer may change even
   * for a snapshot fixed in advance: a scan of them, of any snapshot, reads the whole table.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void aPartitionStatisticsScanIsAReadOfTheWholeTable(boolean ofAFixedSnapshot) {
    createIdentityTables();
    long current = catalog().loadTable(B).currentSnapshot().snapshotId();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    PartitionStatisticsScan scan = txCatalog.loadTable(B).newPartitionStatisticsScan();
    if (ofAFixedSnapshot) {
      scan = scan.useSnapshot(current);
    }
    assertThat(scan.scan()).isEmpty();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // statistics for the snapshot the scan read
    catalog()
        .loadTable(B)
        .updatePartitionStatistics()
        .setPartitionStatistics(
            ImmutableGenericPartitionStatisticsFile.builder()
                .snapshotId(current)
                .path(metadataDir.resolve("partition-stats.parquet").toString())
                .fileSizeInBytes(42L)
                .build())
        .commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aPartitionStatisticsScanHoldsWhileItsTableIsUnchanged(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newPartitionStatisticsScan().scan()).isEmpty();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    if (isolationLevel == SNAPSHOT) {
      catalog().loadTable(B).updateProperties().set("k", "v").commit();
    }

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  /**
   * An engine's distributed planner (Spark's) scans a table without its {@code newScan} or {@code
   * newBatchScan}, so a serializable transaction would not see the read: its tables plan locally.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aSerializableTransactionsTablesPlanTheirScansLocally(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Table txTable = catalogTx.asCatalog().loadTable(B);

    assertThat(txTable).isInstanceOf(SupportsDistributedScanPlanning.class);
    assertThat(((SupportsDistributedScanPlanning) txTable).allowDistributedPlanning())
        .isEqualTo(isolationLevel != SERIALIZABLE);
  }

  /**
   * Plans an incremental scan of {@code table}: of its changelog, or of its appends; from its
   * oldest snapshot, or from after {@code fromExclusive}; to the current snapshot of {@code branch}
   * (main if null), else to {@code toTag}, else over the one snapshot {@code fixedSnapshotId}.
   */
  private static void planIncrementalScan(
      Table table,
      boolean changelog,
      Long fromExclusive,
      String branch,
      String toTag,
      Long fixedSnapshotId) {
    IncrementalScan<?, ?, ?> scan =
        changelog
            ? range(
                table.newIncrementalChangelogScan(), fromExclusive, branch, toTag, fixedSnapshotId)
            : range(
                table.newIncrementalAppendScan(), fromExclusive, branch, toTag, fixedSnapshotId);
    assertThat(Iterables.size(scan.planFiles())).isPositive();
  }

  private static void planIncrementalScan(Table table, boolean changelog) {
    planIncrementalScan(table, changelog, null, null, null, null);
  }

  private static <S extends IncrementalScan<S, ?, ?>> S range(
      S scan, Long fromExclusive, String branch, String toTag, Long fixedSnapshotId) {
    S ranged = fromExclusive != null ? scan.fromSnapshotExclusive(fromExclusive) : scan;
    ranged = branch != null ? ranged.useBranch(branch) : ranged;
    if (toTag != null) {
      return ranged.toSnapshot(toTag);
    }

    if (fixedSnapshotId != null) {
      return ranged.fromSnapshotInclusive(fixedSnapshotId).toSnapshot(fixedSnapshotId);
    }

    return ranged;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anIncrementalScanReadFailsOnRowsItRead(boolean changelog) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // rows the TX's scan would have read
    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anIncrementalScanOfABranchFailsOnRowsItRead(boolean changelog) {
    createIdentityTables();
    Table table = catalog().loadTable(B);
    table.manageSnapshots().createBranch("br", table.currentSnapshot().snapshotId()).commit();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog, null, "br", null, null);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // rows the TX's scan of the branch would have read
    table.newFastAppend().appendFile(idFile("b-2", 1)).toBranch("br").commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anIncrementalScanReadHoldsWhileItsTableIsUnchanged(boolean changelog) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  /** A change another writer makes to a table that leaves its main branch alone. */
  protected enum ChangeLeavingMain {
    ANOTHER_BRANCH,
    PROPERTY,
    EXPIRY
  }

  /**
   * An incremental scan to main's current snapshot is judged as a scan of main is: by the rows it
   * read on a catalog that judges scan reads by their ref, else by the table's version.
   */
  @ParameterizedTest
  @CsvSource({
    "false, ANOTHER_BRANCH",
    "false, PROPERTY",
    "false, EXPIRY",
    "true, ANOTHER_BRANCH",
    "true, PROPERTY",
    "true, EXPIRY"
  })
  public void anIncrementalScanReadAndAChangeThatLeavesItsRefAlone(
      boolean changelog, ChangeLeavingMain change) {
    createIdentityTables();
    Table table = catalog().loadTable(B);
    long first = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(idFile("b-2", 1)).commit();
    table.manageSnapshots().createBranch("br", table.currentSnapshot().snapshotId()).commit();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    // the appends after the first snapshot, to main's current snapshot
    planIncrementalScan(txCatalog.loadTable(B), changelog, first, null, null, null);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    switch (change) {
      case ANOTHER_BRANCH:
        table.newFastAppend().appendFile(idFile("b-3", 1)).toBranch("br").commit();
        break;
      case PROPERTY:
        table.updateProperties().set("k", "v").commit();
        break;
      case EXPIRY:
        // a snapshot before the scan's range
        table.expireSnapshots().expireSnapshotId(first).cleanExpiredFiles(false).commit();
        break;
      default:
        throw new IllegalArgumentException("Unknown change: " + change);
    }

    if (judgesScanReadsByRef()) {
      catalogTx.commitTransaction();
      assertThat(snapshots(A)).isEqualTo(2);
    } else {
      assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void aSnapshotTransactionRecordsNoIncrementalScan(boolean changelog) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SNAPSHOT);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anIncrementalScanOfAFixedRangeIsNotARead(boolean changelog) {
    createIdentityTables();
    long first = catalog().loadTable(B).currentSnapshot().snapshotId();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog, null, null, null, first);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // rows a scan to main's current snapshot would have read
    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 1)).commit();

    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(2);
  }

  /**
   * A range that ends at a tag reads the tag, as a scan of the tag does: another writer may move
   * it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void anIncrementalScanToATagFailsWhenTheTagMoves(boolean changelog) {
    createIdentityTables();
    long first = catalog().loadTable(B).currentSnapshot().snapshotId();
    catalog().loadTable(B).manageSnapshots().createTag("t", first).commit();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    planIncrementalScan(txCatalog.loadTable(B), changelog, null, null, "t", null);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    Table table = catalog().loadTable(B);
    table.newFastAppend().appendFile(idFile("b-2", 1)).commit();
    table.manageSnapshots().replaceTag("t", table.currentSnapshot().snapshotId()).commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  /** {@code appendsAfter} ends at main's current snapshot, as the incremental scans it precedes. */
  @Test
  @SuppressWarnings("deprecation")
  public void aScanOfAppendsAfterASnapshotFailsOnRowsItRead() {
    createIdentityTables();
    long first = catalog().loadTable(B).currentSnapshot().snapshotId();
    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-2", 2)).commit();
    CatalogTransaction catalogTx = begin(SERIALIZABLE);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.loadTable(B).newScan().appendsAfter(first).planFiles()).hasSize(1);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog().loadTable(B).newFastAppend().appendFile(idFile("b-3", 1)).commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  /**
   * Commits {@code catalogTx}, which makes catalog changes: or, where the catalog does not commit
   * them, checks that it refuses and changes nothing. Returns whether it committed.
   */
  private boolean commitCatalogChanges(CatalogTransaction catalogTx) {
    if (supportsCatalogChanges()) {
      catalogTx.commitTransaction();
      return true;
    }

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOf(UnsupportedOperationException.class);
    return false;
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aDropCommitsWithTheTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();
    assertThat(txCatalog.dropTable(B, false)).isTrue();

    // the TX sees the drop; the catalog does not until the TX commits
    assertThatThrownBy(() -> txCatalog.loadTable(B)).isInstanceOf(NoSuchTableException.class);
    assertThat(txCatalog.tableExists(B)).isFalse();
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactly(A);
    assertThat(txCatalog.dropTable(B, false)).isFalse();
    assertThat(catalog().tableExists(B)).isTrue();

    if (commitCatalogChanges(catalogTx)) {
      assertThat(catalog().tableExists(B)).isFalse();
      assertThat(snapshots(A)).isEqualTo(2);
    } else {
      assertThat(catalog().tableExists(B)).isTrue();
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aTransactionThatFailsDropsNothing(CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    DataFile first = idFile("a-1", 1);
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.dropTable(B, true)).isTrue();
    // a real conflict: the TX rewrites a file a change outside it deletes
    txCatalog.loadTable(A).newRewrite().deleteFile(first).addFile(idFile("a-2", 1)).commit();
    catalog().loadTable(A).newDelete().deleteFile(first).commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    // neither dropped nor purged
    assertThat(catalog().loadTable(B).newScan().planFiles()).hasSize(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aRenameCommitsWithTheTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    TableIdentifier renamed = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();
    txCatalog.renameTable(A, renamed);
    assertThatThrownBy(() -> txCatalog.renameTable(B, renamed))
        .isInstanceOf(AlreadyExistsException.class);

    // the TX sees the table under its new name only, with what it staged
    assertThatThrownBy(() -> txCatalog.loadTable(A)).isInstanceOf(NoSuchTableException.class);
    assertThat(txCatalog.loadTable(renamed).newScan().planFiles()).hasSize(2);
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(B, renamed);
    txCatalog.loadTable(renamed).newFastAppend().appendFile(idFile("a-3", 3)).commit();
    assertThat(catalog().tableExists(renamed)).isFalse();

    if (commitCatalogChanges(catalogTx)) {
      assertThat(catalog().tableExists(A)).isFalse();
      assertThat(snapshots(renamed)).isEqualTo(3);
    } else {
      assertThat(catalog().tableExists(renamed)).isFalse();
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aCreateCommitsWithTheTransaction(CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    Namespace namespace = Namespace.of("created");
    TableIdentifier created = TableIdentifier.of(namespace, "t");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    SupportsNamespaces txNamespaces = (SupportsNamespaces) txCatalog;
    txNamespaces.createNamespace(namespace, ImmutableMap.of("owner", "tx"));
    Table table = txCatalog.buildTable(created, SCHEMA).withPartitionSpec(ID_SPEC).create();
    table.newFastAppend().appendFile(idFile("t-1", 1)).commit();
    txCatalog.loadTable(created).newFastAppend().appendFile(idFile("t-2", 2)).commit();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    assertThat(txNamespaces.namespaceExists(namespace)).isTrue();
    assertThat(txNamespaces.loadNamespaceMetadata(namespace)).containsEntry("owner", "tx");
    assertThat(txCatalog.listTables(namespace)).containsExactly(created);
    assertThat(txCatalog.loadTable(created).newScan().planFiles()).hasSize(2);
    assertThat(catalog().namespaceExists(namespace)).isFalse();

    if (commitCatalogChanges(catalogTx)) {
      assertThat(catalog().loadNamespaceMetadata(namespace)).containsEntry("owner", "tx");
      assertThat(catalog().loadTable(created).newScan().planFiles()).hasSize(2);
      assertThat(snapshots(A)).isEqualTo(2);
    } else {
      assertThat(catalog().namespaceExists(namespace)).isFalse();
      assertThat(snapshots(A)).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void namespaceChangesCommitWithTheTransaction(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    Namespace empty = Namespace.of("empty");
    catalog().createNamespace(empty);
    catalog().setProperties(Namespace.of("ns"), ImmutableMap.of("a", "1", "b", "2"));
    CatalogTransaction catalogTx = begin(isolationLevel);
    SupportsNamespaces txNamespaces = (SupportsNamespaces) catalogTx.asCatalog();
    txNamespaces.setProperties(Namespace.of("ns"), ImmutableMap.of("c", "3"));
    txNamespaces.removeProperties(Namespace.of("ns"), ImmutableSet.of("a"));
    assertThatThrownBy(() -> txNamespaces.dropNamespace(Namespace.of("ns")))
        .isInstanceOf(NamespaceNotEmptyException.class);
    assertThat(txNamespaces.dropNamespace(empty)).isTrue();

    assertThat(txNamespaces.loadNamespaceMetadata(Namespace.of("ns")))
        .containsEntry("b", "2")
        .containsEntry("c", "3")
        .doesNotContainKey("a");
    assertThat(txNamespaces.namespaceExists(empty)).isFalse();
    assertThat(catalog().namespaceExists(empty)).isTrue();

    if (commitCatalogChanges(catalogTx)) {
      assertThat(catalog().loadNamespaceMetadata(Namespace.of("ns")))
          .containsEntry("b", "2")
          .containsEntry("c", "3")
          .doesNotContainKey("a");
      assertThat(catalog().namespaceExists(empty)).isFalse();
    } else {
      assertThat(catalog().loadNamespaceMetadata(Namespace.of("ns"))).containsEntry("a", "1");
      assertThat(catalog().namespaceExists(empty)).isTrue();
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aCreateFailsWhereTheTableAppearedSince(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier created = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.createTable(created, SCHEMA, ID_SPEC);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalog()
        .createTable(created, SCHEMA, ID_SPEC)
        .newFastAppend()
        .appendFile(idFile("c", 1))
        .commit();

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOfAny(CommitFailedException.class, AlreadyExistsException.class);
    assertThat(snapshots(created)).isEqualTo(1);
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aDropFailsWhereTheTableWasReplacedSince(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.dropTable(B, false)).isTrue();

    // another table now has the name the TX dropped
    catalog().dropTable(B, false);
    catalog().createTable(B, SCHEMA, ID_SPEC);

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOfAny(CommitFailedException.class, NoSuchTableException.class);
    assertThat(catalog().tableExists(B)).isTrue();
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aRenameFailsWhereItsTargetAppearedSince(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier renamed = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    catalogTx.asCatalog().renameTable(A, renamed);

    catalog().createTable(renamed, SCHEMA, ID_SPEC);

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOfAny(CommitFailedException.class, AlreadyExistsException.class);
    assertThat(catalog().tableExists(A)).isTrue();
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aTablesOwnTransactionStagesIntoTheCatalogTransaction(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();

    Transaction committed = txCatalog.loadTable(A).newTransaction();
    committed.newFastAppend().appendFile(idFile("a-2", 2)).commit();
    committed.commitTransaction();
    // a table transaction never committed changes nothing
    Transaction abandoned = txCatalog.loadTable(A).newTransaction();
    abandoned.newFastAppend().appendFile(idFile("a-3", 3)).commit();
    assertThat(snapshots(A)).isEqualTo(1);
    assertThat(txCatalog.loadTable(A).newScan().planFiles()).hasSize(2);

    catalogTx.commitTransaction();
    assertThat(catalog().loadTable(A).newScan().planFiles()).hasSize(2);
  }

  /**
   * Table A's history for an expiry: a-1 added by the first snapshot and deleted by the second, and
   * a-2 added by the third. Expiring the first two leaves a-1 unreferenced. Returns the ids of the
   * first two.
   */
  private long[] historyWithADeletedFile() {
    createIdentityTables();
    Table table = catalog().loadTable(A);
    long first = table.currentSnapshot().snapshotId();
    table.newDelete().deleteFile(idFile("a-1", 1)).commit();
    long second = catalog().loadTable(A).currentSnapshot().snapshotId();
    catalog().loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();
    assertThat(snapshots(A)).isEqualTo(3);
    return new long[] {first, second};
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNestedExpiryDeletesFilesOnlyOnceTheCatalogTransactionCommits(
      CatalogTransaction.IsolationLevel isolationLevel) {
    long[] expired = historyWithADeletedFile();
    java.util.Set<String> deleted = java.util.concurrent.ConcurrentHashMap.newKeySet();

    // abandoned: the catalog still names what the nested expiry removed
    CatalogTransaction abandoned = begin(isolationLevel);
    Transaction nested = abandoned.asCatalog().loadTable(A).newTransaction();
    nested
        .expireSnapshots()
        .expireSnapshotId(expired[0])
        .expireSnapshotId(expired[1])
        .deleteWith(deleted::add)
        .commit();
    nested.commitTransaction();
    assertThat(deleted).isEmpty();
    assertThat(snapshots(A)).isEqualTo(3);

    CatalogTransaction committed = begin(isolationLevel);
    Transaction again = committed.asCatalog().loadTable(A).newTransaction();
    again
        .expireSnapshots()
        .expireSnapshotId(expired[0])
        .expireSnapshotId(expired[1])
        .deleteWith(deleted::add)
        .commit();
    again.commitTransaction();
    assertThat(deleted).isEmpty();
    committed.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(1);
    assertThat(deleted).contains(idFile("a-1", 1).location());
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void anExpiryDeletesFilesOnceTheCatalogTransactionCommits(
      CatalogTransaction.IsolationLevel isolationLevel) {
    long[] expired = historyWithADeletedFile();
    java.util.Set<String> deleted = java.util.concurrent.ConcurrentHashMap.newKeySet();

    CatalogTransaction catalogTx = begin(isolationLevel);
    catalogTx
        .asCatalog()
        .loadTable(A)
        .expireSnapshots()
        .expireSnapshotId(expired[0])
        .expireSnapshotId(expired[1])
        .deleteWith(deleted::add)
        .commit();
    assertThat(deleted).isEmpty();
    catalogTx.commitTransaction();
    assertThat(snapshots(A)).isEqualTo(1);
    assertThat(deleted).contains(idFile("a-1", 1).location());
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void anExpiryOfATableTheTransactionRenamesDeletesFilesOnceItCommits(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    long first = historyWithADeletedFile()[0];
    // a fourth snapshot deletes a-2: the third's manifest of it is then the third's alone
    long third = catalog().loadTable(A).currentSnapshot().snapshotId();
    catalog().loadTable(A).newDelete().deleteFile(idFile("a-2", 2)).commit();
    java.util.Set<String> deleted = java.util.concurrent.ConcurrentHashMap.newKeySet();
    TableIdentifier renamed = TableIdentifier.of("ns", "c");
    Table before = catalog().loadTable(A);

    // one expiry nested, one on the table: each reads the table back under its new name
    CatalogTransaction catalogTx = begin(isolationLevel);
    Transaction nested = catalogTx.asCatalog().loadTable(A).newTransaction();
    nested.expireSnapshots().expireSnapshotId(first).deleteWith(deleted::add).commit();
    nested.commitTransaction();
    catalogTx
        .asCatalog()
        .loadTable(A)
        .expireSnapshots()
        .expireSnapshotId(third)
        .deleteWith(deleted::add)
        .commit();
    catalogTx.asCatalog().renameTable(A, renamed);
    catalogTx.commitTransaction();

    // each deleted the metadata files that only its snapshot reached
    Table after = catalog().loadTable(renamed);
    assertThat(snapshots(renamed)).isEqualTo(2);
    java.util.Set<String> kept = java.util.concurrent.ConcurrentHashMap.newKeySet();
    after.snapshots().forEach(snapshot -> kept.addAll(metadataFiles(after, snapshot)));
    for (long expired : new long[] {first, third}) {
      java.util.Set<String> own = metadataFiles(before, before.snapshot(expired));
      own.removeAll(kept);
      assertThat(own).as("the files only snapshot %s reached", expired).isNotEmpty();
      assertThat(deleted).containsAll(own);
    }
  }

  /**
   * The manifest list of {@code snapshot}, where the table keeps one as a file, and its manifests.
   */
  private static java.util.Set<String> metadataFiles(Table table, Snapshot snapshot) {
    java.util.Set<String> files = java.util.concurrent.ConcurrentHashMap.newKeySet();
    if (snapshot.manifestListLocation() != null) {
      files.add(snapshot.manifestListLocation());
    }
    snapshot.allManifests(table.io()).forEach(manifest -> files.add(manifest.path()));
    return files;
  }

  /** View {@code identifier} over the tables, as {@code sql} selects. */
  private View createView(TableIdentifier identifier, String sql) {
    return ((ViewCatalog) catalog())
        .buildView(identifier)
        .withSchema(SCHEMA)
        .withDefaultNamespace(identifier.namespace())
        .withQuery("spark", sql)
        .create();
  }

  private static String sql(View view) {
    return view.sqlFor("spark").sql();
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void viewChangesCommitWithTheTransaction(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier replaced = TableIdentifier.of("ns", "replaced");
    TableIdentifier altered = TableIdentifier.of("ns", "altered");
    TableIdentifier moved = TableIdentifier.of("ns", "moved");
    TableIdentifier dropped = TableIdentifier.of("ns", "dropped");
    TableIdentifier created = TableIdentifier.of("ns", "created");
    TableIdentifier renamed = TableIdentifier.of("ns", "renamed");
    createView(replaced, "SELECT * FROM a");
    createView(altered, "SELECT * FROM a");
    createView(moved, "SELECT * FROM b");
    createView(dropped, "SELECT * FROM b");

    CatalogTransaction catalogTx = begin(isolationLevel);
    ViewCatalog txViews = catalogTx.asViewCatalog();
    assertThat(catalogTx.asCatalog()).isInstanceOf(ViewCatalog.class);
    txViews
        .buildView(created)
        .withSchema(SCHEMA)
        .withDefaultNamespace(created.namespace())
        .withQuery("spark", "SELECT id FROM a")
        .withProperty("owner", "tx")
        .create();
    txViews
        .buildView(replaced)
        .withSchema(SCHEMA)
        .withDefaultNamespace(replaced.namespace())
        .withQuery("spark", "SELECT id FROM b")
        .replace();
    txViews.loadView(altered).updateProperties().set("k", "v").commit();
    txViews.renameView(moved, renamed);
    assertThat(txViews.dropView(dropped)).isTrue();
    catalogTx.asCatalog().loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // the TX sees its view changes; the catalog does not until the TX commits
    assertThat(txViews.listViews(Namespace.of("ns")))
        .containsExactlyInAnyOrder(created, replaced, altered, renamed);
    assertThat(sql(txViews.loadView(created))).isEqualTo("SELECT id FROM a");
    assertThat(sql(txViews.loadView(replaced))).isEqualTo("SELECT id FROM b");
    assertThat(txViews.loadView(altered).properties()).containsEntry("k", "v");
    assertThat(txViews.viewExists(moved)).isFalse();
    assertThat(txViews.viewExists(dropped)).isFalse();
    assertThat(txViews.dropView(dropped)).isFalse();
    ViewCatalog views = (ViewCatalog) catalog();
    assertThat(views.viewExists(created)).isFalse();
    assertThat(sql(views.loadView(replaced))).isEqualTo("SELECT * FROM a");
    assertThat(views.viewExists(dropped)).isTrue();

    catalogTx.commitTransaction();
    assertThat(views.listViews(Namespace.of("ns")))
        .containsExactlyInAnyOrder(created, replaced, altered, renamed);
    assertThat(sql(views.loadView(created))).isEqualTo("SELECT id FROM a");
    assertThat(views.loadView(created).properties()).containsEntry("owner", "tx");
    assertThat(sql(views.loadView(replaced))).isEqualTo("SELECT id FROM b");
    assertThat(views.loadView(replaced).versions()).hasSize(2);
    assertThat(views.loadView(altered).properties()).containsEntry("k", "v");
    assertThat(sql(views.loadView(renamed))).isEqualTo("SELECT * FROM b");
    assertThat(snapshots(A)).isEqualTo(2);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aViewChangeFailsWhereTheViewChangedSince(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier view = TableIdentifier.of("ns", "v");
    createView(view, "SELECT * FROM a");
    CatalogTransaction catalogTx = begin(isolationLevel);
    catalogTx.asViewCatalog().loadView(view).updateProperties().set("k", "tx").commit();
    catalogTx.asCatalog().loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // a view's metadata is replaced whole: any change since the TX read it is a conflict
    ((ViewCatalog) catalog()).loadView(view).updateProperties().set("other", "1").commit();

    assertThatThrownBy(catalogTx::commitTransaction).isInstanceOf(CommitFailedException.class);
    assertThat(((ViewCatalog) catalog()).loadView(view).properties())
        .doesNotContainKey("k")
        .containsEntry("other", "1");
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void tablesAndViewsShareNamesInATransaction(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier view = TableIdentifier.of("ns", "v");
    createView(view, "SELECT * FROM a");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    ViewCatalog txViews = catalogTx.asViewCatalog();

    // a name a table or view holds is taken, in the transaction as in the catalog
    assertThatThrownBy(
            () ->
                txViews
                    .buildView(A)
                    .withSchema(SCHEMA)
                    .withDefaultNamespace(A.namespace())
                    .withQuery("spark", "SELECT 1")
                    .create())
        .isInstanceOf(AlreadyExistsException.class);
    assertThatThrownBy(() -> txViews.renameView(view, B))
        .isInstanceOf(AlreadyExistsException.class);
    assertThat(txViews.viewExists(view)).isTrue();
    assertThatThrownBy(() -> txCatalog.createTable(view, SCHEMA, ID_SPEC))
        .isInstanceOf(AlreadyExistsException.class);
    assertThatThrownBy(() -> txCatalog.renameTable(A, view))
        .isInstanceOf(AlreadyExistsException.class);
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    catalogTx.commitTransaction();
    assertThat(((ViewCatalog) catalog()).listViews(Namespace.of("ns"))).containsExactly(view);
    assertThat(catalog().listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B);
    assertThat(snapshots(A)).isEqualTo(2);
  }

  /**
   * Whether a transaction's create or rename may take a name the same transaction frees of the
   * other kind: a view's where it drops a table, a table's where it drops a view.
   */
  protected boolean takesNamesItFreesAcrossKinds() {
    return true;
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNameATransactionFreesIsFreeForTheOtherKind(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier view = TableIdentifier.of("ns", "v");
    createView(view, "SELECT * FROM a");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    ViewCatalog txViews = catalogTx.asViewCatalog();
    assertThat(txCatalog.dropTable(B, false)).isTrue();
    txViews
        .buildView(B)
        .withSchema(SCHEMA)
        .withDefaultNamespace(B.namespace())
        .withQuery("spark", "SELECT * FROM a")
        .create();
    assertThat(txViews.dropView(view)).isTrue();
    txCatalog.renameTable(A, view);

    ViewCatalog views = (ViewCatalog) catalog();
    if (takesNamesItFreesAcrossKinds()) {
      catalogTx.commitTransaction();
      assertThat(views.listViews(Namespace.of("ns"))).containsExactly(B);
      assertThat(catalog().listTables(Namespace.of("ns"))).containsExactly(view);
      assertThat(snapshots(view)).isEqualTo(1);
    } else {
      // refused as a whole: nothing applies
      assertThatThrownBy(catalogTx::commitTransaction)
          .isInstanceOfAny(AlreadyExistsException.class, CommitFailedException.class);
      assertThat(views.listViews(Namespace.of("ns"))).containsExactly(view);
      assertThat(catalog().listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B);
    }
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNamespaceDropCountsItsViews(CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    Namespace namespace = Namespace.of("views_only");
    TableIdentifier view = TableIdentifier.of(namespace, "v");
    catalog().createNamespace(namespace);
    createView(view, "SELECT 1");
    CatalogTransaction catalogTx = begin(isolationLevel);
    SupportsNamespaces txNamespaces = (SupportsNamespaces) catalogTx.asCatalog();

    assertThatThrownBy(() -> txNamespaces.dropNamespace(namespace))
        .isInstanceOf(NamespaceNotEmptyException.class);
    assertThat(catalogTx.asViewCatalog().dropView(view)).isTrue();
    assertThat(txNamespaces.dropNamespace(namespace)).isTrue();

    catalogTx.commitTransaction();
    assertThat(catalog().namespaceExists(namespace)).isFalse();
    assertThat(((ViewCatalog) catalog()).viewExists(view)).isFalse();
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aViewCreateFailsWhereTheNameWasTakenSince(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier created = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    catalogTx
        .asViewCatalog()
        .buildView(created)
        .withSchema(SCHEMA)
        .withDefaultNamespace(created.namespace())
        .withQuery("spark", "SELECT * FROM a")
        .create();
    catalogTx.asCatalog().loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    // a table now has the name the TX's view takes
    catalog().createTable(created, SCHEMA, ID_SPEC);

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOfAny(CommitFailedException.class, AlreadyExistsException.class);
    assertThat(((ViewCatalog) catalog()).viewExists(created)).isFalse();
    assertThat(snapshots(A)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void viewChangesAreRefusedWhereTheCatalogCommitsNone(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && !supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier view = TableIdentifier.of("ns", "v");
    createView(view, "SELECT * FROM a");
    CatalogTransaction catalogTx = begin(isolationLevel);
    assertThat(catalogTx.asViewCatalog().dropView(view)).isTrue();
    catalogTx.asCatalog().loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    assertThat(commitCatalogChanges(catalogTx)).isFalse();
    assertThat(((ViewCatalog) catalog()).viewExists(view)).isTrue();
    assertThat(snapshots(A)).isEqualTo(1);
  }

  /**
   * Stages {@code stage}, an operation another writer has since made impossible, which a catalog
   * may refuse as it stages ({@code refused}) or let through, the transaction having checked it
   * against the catalog's names as it first read them: then the commit refuses it, as a whole.
   * Returns whether it was staged.
   */
  private boolean stagedThenRefused(
      CatalogTransaction catalogTx, Runnable stage, Class<?>... refused) {
    try {
      stage.run();
    } catch (RuntimeException e) {
      assertThat(e).isInstanceOfAny(refused);
      return false;
    }

    assertThatThrownBy(catalogTx::commitTransaction)
        .isInstanceOfAny(
            CommitFailedException.class,
            AlreadyExistsException.class,
            NoSuchNamespaceException.class);
    return true;
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aTableCreatedSinceTheTransactionReadItsNamesFailsItsCommit(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier first = TableIdentifier.of("ns", "c");
    TableIdentifier raced = TableIdentifier.of("ns", "d");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.createTable(first, SCHEMA, ID_SPEC);
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B, first);

    catalog()
        .createTable(raced, SCHEMA, ID_SPEC)
        .newFastAppend()
        .appendFile(idFile("d", 1))
        .commit();

    if (stagedThenRefused(
        catalogTx,
        () -> txCatalog.createTable(raced, SCHEMA, ID_SPEC),
        AlreadyExistsException.class)) {
      assertThat(catalog().tableExists(first)).isFalse();
    }

    assertThat(snapshots(raced)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNamespaceCreatedSinceTheTransactionReadItsNamesFailsItsCommit(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    Namespace first = Namespace.of("first");
    Namespace raced = Namespace.of("raced");
    CatalogTransaction catalogTx = begin(isolationLevel);
    SupportsNamespaces txNamespaces = (SupportsNamespaces) catalogTx.asCatalog();
    assertThat(txNamespaces.namespaceExists(raced)).isFalse();
    txNamespaces.createNamespace(first, ImmutableMap.of("owner", "tx"));

    catalog().createNamespace(raced, ImmutableMap.of("owner", "other"));

    if (stagedThenRefused(
        catalogTx,
        () -> txNamespaces.createNamespace(raced, ImmutableMap.of("owner", "tx")),
        AlreadyExistsException.class)) {
      assertThat(catalog().namespaceExists(first)).isFalse();
    }

    assertThat(catalog().loadNamespaceMetadata(raced)).containsEntry("owner", "other");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aViewCreatedSinceTheTransactionReadItsNamesFailsItsCommit(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier first = TableIdentifier.of("ns", "v1");
    TableIdentifier raced = TableIdentifier.of("ns", "v2");
    CatalogTransaction catalogTx = begin(isolationLevel);
    ViewCatalog txViews = catalogTx.asViewCatalog();
    txViews
        .buildView(first)
        .withSchema(SCHEMA)
        .withDefaultNamespace(first.namespace())
        .withQuery("spark", "SELECT * FROM a")
        .create();

    createView(raced, "SELECT * FROM b");

    if (stagedThenRefused(
        catalogTx,
        () ->
            txViews
                .buildView(raced)
                .withSchema(SCHEMA)
                .withDefaultNamespace(raced.namespace())
                .withQuery("spark", "SELECT * FROM a")
                .create(),
        AlreadyExistsException.class)) {
      assertThat(((ViewCatalog) catalog()).viewExists(first)).isFalse();
    }

    assertThat(sql(((ViewCatalog) catalog()).loadView(raced))).isEqualTo("SELECT * FROM b");
  }

  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNamespaceDroppedSinceTheTransactionReadItsNamesFailsItsCommit(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsCatalogChanges()).isTrue();
    createIdentityTables();
    Namespace dropped = Namespace.of("dropped");
    catalog().createNamespace(dropped);
    TableIdentifier first = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(((SupportsNamespaces) txCatalog).namespaceExists(dropped)).isTrue();
    txCatalog.createTable(first, SCHEMA, ID_SPEC);

    catalog().dropNamespace(dropped);

    if (stagedThenRefused(
        catalogTx,
        () -> txCatalog.createTable(TableIdentifier.of(dropped, "t"), SCHEMA, ID_SPEC),
        NoSuchNamespaceException.class)) {
      assertThat(catalog().tableExists(first)).isFalse();
    }

    assertThat(catalog().namespaceExists(dropped)).isFalse();
  }

  /**
   * A transaction refuses an operation only where the catalog does now: a name its names hold, or a
   * namespace they lack, is asked of the catalog again first.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void namesChangedSinceTheTransactionReadThemAreCheckedAgainBeforeARefusal(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    Namespace emptied = Namespace.of("emptied");
    TableIdentifier inEmptied = TableIdentifier.of(emptied, "t");
    catalog().createNamespace(emptied);
    catalog().createTable(inEmptied, SCHEMA, ID_SPEC);
    Namespace late = Namespace.of("late");
    Namespace freed = Namespace.of("freed");
    catalog().createNamespace(freed);
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    SupportsNamespaces txNamespaces = (SupportsNamespaces) txCatalog;
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B);
    assertThat(txCatalog.listTables(emptied)).containsExactly(inEmptied);
    assertThat(txNamespaces.namespaceExists(late)).isFalse();
    assertThat(txNamespaces.namespaceExists(freed)).isTrue();

    // another writer frees a name, empties a namespace, drops one and creates another
    catalog().dropTable(B, false);
    catalog().dropTable(inEmptied, false);
    catalog().dropNamespace(freed);
    catalog().createNamespace(late);

    txCatalog.createTable(B, SCHEMA, ID_SPEC);
    txCatalog.createTable(TableIdentifier.of(late, "t"), SCHEMA, ID_SPEC);
    assertThat(txCatalog.listTables(late)).containsExactly(TableIdentifier.of(late, "t"));
    txNamespaces.createNamespace(freed);
    assertThat(txNamespaces.dropNamespace(emptied)).isTrue();
    txCatalog.loadTable(A).newFastAppend().appendFile(idFile("a-2", 2)).commit();

    if (commitCatalogChanges(catalogTx)) {
      assertThat(snapshots(B)).isZero();
      assertThat(catalog().tableExists(TableIdentifier.of(late, "t"))).isTrue();
      assertThat(catalog().namespaceExists(freed)).isTrue();
      assertThat(catalog().namespaceExists(emptied)).isFalse();
      assertThat(snapshots(A)).isEqualTo(2);
    }
  }

  /**
   * A transaction's listings are of the catalog's names as it first read them, with its own
   * changes: they read the same each time.
   */
  @Test
  public void aTransactionsListingsAreOfTheNamesItRead() {
    createIdentityTables();
    CatalogTransaction catalogTx = begin(SNAPSHOT);
    Catalog txCatalog = catalogTx.asCatalog();
    SupportsNamespaces txNamespaces = (SupportsNamespaces) txCatalog;
    TableIdentifier created = TableIdentifier.of("ns", "c");
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B);
    assertThat(txNamespaces.namespaceExists(Namespace.of("other"))).isFalse();
    assertThat(txNamespaces.listNamespaces(Namespace.empty())).containsExactly(Namespace.of("ns"));

    catalog().createTable(TableIdentifier.of("ns", "d"), SCHEMA, ID_SPEC);
    catalog().createNamespace(Namespace.of("other"));
    txCatalog.createTable(created, SCHEMA, ID_SPEC);

    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B, created);
    assertThat(txNamespaces.namespaceExists(Namespace.of("other"))).isFalse();
    assertThat(txNamespaces.listNamespaces(Namespace.empty())).containsExactly(Namespace.of("ns"));
  }

  /**
   * A table the transaction dropped or renamed away keeps its name from a create in the
   * transaction, as the catalog's table builder still finds it; so does one another writer created
   * since the transaction read the catalog's names, once the transaction loaded it.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aTableTheTransactionDroppedOrRenamedAwayKeepsItsNameFromACreate(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    TableIdentifier renamed = TableIdentifier.of("ns", "c");
    TableIdentifier late = TableIdentifier.of("ns", "late");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B);
    catalog().createTable(late, SCHEMA, ID_SPEC);

    assertThat(txCatalog.dropTable(B, false)).isTrue();
    assertThatThrownBy(() -> txCatalog.createTable(B, SCHEMA, ID_SPEC))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");
    txCatalog.renameTable(A, renamed);
    assertThatThrownBy(() -> txCatalog.createTable(A, SCHEMA, ID_SPEC))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");
    assertThat(txCatalog.loadTable(late)).isNotNull();
    assertThat(txCatalog.dropTable(late, false)).isTrue();
    assertThatThrownBy(() -> txCatalog.createTable(late, SCHEMA, ID_SPEC))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("already exists");

    if (commitCatalogChanges(catalogTx)) {
      assertThat(catalog().listTables(Namespace.of("ns"))).containsExactly(renamed);
    }
  }

  /** A table or view the transaction created and dropped is neither; its name is free again. */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aNameTheTransactionCreatedAndDroppedIsFreeAgain(
      CatalogTransaction.IsolationLevel isolationLevel) {
    createIdentityTables();
    TableIdentifier created = TableIdentifier.of("ns", "c");
    CatalogTransaction catalogTx = begin(isolationLevel);
    Catalog txCatalog = catalogTx.asCatalog();
    txCatalog.createTable(created, SCHEMA, ID_SPEC);
    assertThat(txCatalog.dropTable(created, false)).isTrue();
    assertThatThrownBy(() -> txCatalog.loadTable(created))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("does not exist");
    txCatalog
        .createTable(created, SCHEMA, ID_SPEC)
        .newFastAppend()
        .appendFile(idFile("c", 1))
        .commit();
    assertThat(txCatalog.listTables(Namespace.of("ns"))).containsExactlyInAnyOrder(A, B, created);

    if (commitCatalogChanges(catalogTx)) {
      assertThat(snapshots(created)).isEqualTo(1);
    }
  }

  /**
   * A view the transaction created and dropped is neither, and one of the catalog's it dropped
   * frees its name for a view the transaction creates.
   */
  @ParameterizedTest
  @EnumSource(CatalogTransaction.IsolationLevel.class)
  public void aViewNameTheTransactionFreedTakesANewView(
      CatalogTransaction.IsolationLevel isolationLevel) {
    assumeThat(supportsViews() && supportsCatalogChanges()).isTrue();
    createIdentityTables();
    TableIdentifier created = TableIdentifier.of("ns", "created");
    TableIdentifier replaced = TableIdentifier.of("ns", "replaced");
    createView(replaced, "SELECT * FROM a");
    CatalogTransaction catalogTx = begin(isolationLevel);
    ViewCatalog txViews = catalogTx.asViewCatalog();
    for (String sql : Arrays.asList("SELECT * FROM a", "SELECT * FROM b")) {
      txViews
          .buildView(created)
          .withSchema(SCHEMA)
          .withDefaultNamespace(created.namespace())
          .withQuery("spark", sql)
          .create();
      if (sql.endsWith("a")) {
        assertThat(txViews.dropView(created)).isTrue();
      }
    }

    assertThat(txViews.dropView(replaced)).isTrue();
    txViews
        .buildView(replaced)
        .withSchema(SCHEMA)
        .withDefaultNamespace(replaced.namespace())
        .withQuery("spark", "SELECT * FROM b")
        .create();

    catalogTx.commitTransaction();
    ViewCatalog views = (ViewCatalog) catalog();
    assertThat(sql(views.loadView(created))).isEqualTo("SELECT * FROM b");
    assertThat(sql(views.loadView(replaced))).isEqualTo("SELECT * FROM b");
    assertThat(views.loadView(replaced).versions()).hasSize(1);
  }
}
