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
package org.apache.iceberg;

import static org.apache.iceberg.NullOrder.NULLS_FIRST;
import static org.apache.iceberg.PartitionSpec.unpartitioned;
import static org.apache.iceberg.SortDirection.ASC;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ParameterizedTestExtension.class)
public class TestReplaceTransaction extends TestBase {

  @TestTemplate
  public void testReplaceTransactionWithCustomSortOrder() {
    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    SortOrder newSortOrder = SortOrder.builderFor(schema).asc("id", NULLS_FIRST).build();

    Map<String, String> props = Maps.newHashMap();
    Transaction replace =
        TestTables.beginReplace(tableDir, "test", schema, unpartitioned(), newSortOrder, props);
    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());

    PartitionSpec v2Expected = PartitionSpec.builderFor(table.schema()).withSpecId(1).build();
    V2Assert.assertEquals("Table should have an unpartitioned spec", v2Expected, table.spec());

    PartitionSpec v1Expected =
        PartitionSpec.builderFor(table.schema())
            .alwaysNull("data", "data_bucket")
            .withSpecId(1)
            .build();
    V1Assert.assertEquals("Table should have a spec with one void field", v1Expected, table.spec());

    assertThat(table.sortOrders()).hasSize(2);
    SortOrder sortOrder = table.sortOrder();
    assertThat(sortOrder.orderId()).isEqualTo(1);
    assertThat(sortOrder.fields()).hasSize(1);
    assertThat(sortOrder.fields().get(0).direction()).isEqualTo(ASC);
    assertThat(sortOrder.fields().get(0).nullOrder()).isEqualTo(NULLS_FIRST);
    Transform<?, ?> transform = Transforms.identity();
    assertThat(sortOrder.fields().get(0).transform()).isEqualTo(transform);
  }

  @TestTemplate
  public void testReplaceTransaction() {
    Schema newSchema =
        new Schema(
            required(4, "id", Types.IntegerType.get()),
            required(5, "data", Types.StringType.get()));

    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    Transaction replace = TestTables.beginReplace(tableDir, "test", newSchema, unpartitioned());
    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());

    PartitionSpec v2Expected = PartitionSpec.builderFor(table.schema()).withSpecId(1).build();
    V2Assert.assertEquals("Table should have an unpartitioned spec", v2Expected, table.spec());

    PartitionSpec v1Expected =
        PartitionSpec.builderFor(table.schema())
            .alwaysNull("data", "data_bucket")
            .withSpecId(1)
            .build();
    V1Assert.assertEquals("Table should have a spec with one void field", v1Expected, table.spec());

    assertThat(table.sortOrders()).hasSize(1);
    assertThat(table.sortOrder().orderId()).isEqualTo(0);
    assertThat(table.sortOrder().isUnsorted()).isTrue();
  }

  @TestTemplate
  public void testReplaceWithIncompatibleSchemaUpdate() {
    assumeThat(formatVersion)
        .as("Fails early for v1 tables because partition spec cannot drop a field")
        .isEqualTo(2);

    Schema newSchema = new Schema(required(4, "obj_id", Types.IntegerType.get()));

    Snapshot start = table.currentSnapshot();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    Transaction replace = TestTables.beginReplace(tableDir, "test", newSchema, unpartitioned());
    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.schema().asStruct())
        .isEqualTo(new Schema(required(3, "obj_id", Types.IntegerType.get())).asStruct());
  }

  @TestTemplate
  public void testReplaceWithNewPartitionSpec() {
    PartitionSpec newSpec = PartitionSpec.unpartitioned();

    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), newSpec);
    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());

    PartitionSpec v2Expected = PartitionSpec.builderFor(table.schema()).withSpecId(1).build();
    V2Assert.assertEquals("Table should have an unpartitioned spec", v2Expected, table.spec());

    PartitionSpec v1Expected =
        PartitionSpec.builderFor(table.schema())
            .alwaysNull("data", "data_bucket")
            .withSpecId(1)
            .build();
    V1Assert.assertEquals("Table should have a spec with one void field", v1Expected, table.spec());
  }

  @TestTemplate
  public void testReplaceWithNewData() {
    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());

    replace.newAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNotNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());

    validateSnapshot(null, table.currentSnapshot(), FILE_B, FILE_C, FILE_D);
  }

  @TestTemplate
  public void testReplaceDetectsUncommittedChangeOnCommit() {
    assertThat(version()).isEqualTo(0);

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());

    replace
        .newAppend() // not committed
        .appendFile(FILE_B)
        .appendFile(FILE_C)
        .appendFile(FILE_D);

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot commit transaction: last operation has not committed");

    assertThat(version()).isEqualTo(0);
  }

  @TestTemplate
  public void testReplaceDetectsUncommittedChangeOnTableCommit() {
    assertThat(version()).isEqualTo(0);

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());

    replace
        .table()
        .newAppend() // not committed
        .appendFile(FILE_B)
        .appendFile(FILE_C)
        .appendFile(FILE_D);

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot commit transaction: last operation has not committed");

    assertThat(version()).isEqualTo(0);
  }

  @TestTemplate
  public void testReplaceTransactionRetry() {
    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());

    replace.newAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    // trigger eventual transaction retry
    ((TestTables.TestTableOperations) ((BaseTransaction) replace).ops()).failCommits(1);

    replace.commitTransaction();

    table.refresh();

    assertThat(version()).isEqualTo(2);
    assertThat(table.currentSnapshot()).isNotNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());

    validateSnapshot(null, table.currentSnapshot(), FILE_B, FILE_C, FILE_D);
  }

  @TestTemplate
  public void testReplaceTransactionConflict() {
    Snapshot start = table.currentSnapshot();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1);

    validateSnapshot(start, table.currentSnapshot(), FILE_A);
    Set<File> manifests = Sets.newHashSet(listManifestFiles());

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());

    replace.newAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    // keep failing to trigger eventual transaction failure
    ((TestTables.TestTableOperations) ((BaseTransaction) replace).ops()).failCommits(100);

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Injected failure");

    assertThat(version()).isEqualTo(1);

    table.refresh();

    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    assertThat(listManifestFiles()).containsExactlyElementsOf(manifests);
  }

  @TestTemplate
  public void testReplaceTransactionWithConcurrentExpiry() {
    table.newAppend().appendFile(FILE_A).commit();
    long expiredId = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(FILE_B).commit();
    long keptId = table.currentSnapshot().snapshotId();

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());
    replace.newAppend().appendFile(FILE_C).commit();

    table.expireSnapshots().expireSnapshotId(expiredId).commit();
    replace.commitTransaction();

    table.refresh();
    assertThat(table.snapshot(expiredId)).isNull();
    assertThat(table.snapshot(keptId)).isNotNull();
    assertThat(table.snapshots()).hasSize(2);
    validateSnapshot(null, table.currentSnapshot(), FILE_C);
  }

  @TestTemplate
  public void testReplaceTransactionKeepsConcurrentHistory() {
    // TestTables assigns sequential snapshot ids, which collide between the two writers
    table.updateProperties().set("random-snapshot-ids", "true").commit();
    table.newAppend().appendFile(FILE_A).commit();
    long first = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("branch", first).commit();

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());
    replace.newAppend().appendFile(FILE_C).commit();

    // other writers commit to main and to a branch, tag a snapshot and disable GC
    Table other = TestTables.load(tableDir, "test");
    other.newAppend().appendFile(FILE_B).commit();
    long concurrent = other.currentSnapshot().snapshotId();
    other.newAppend().appendFile(FILE_D).toBranch("branch").commit();
    long branchCommit = other.refs().get("branch").snapshotId();
    other.manageSnapshots().createTag("tag", first).commit();
    other.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();

    replace.commitTransaction();

    // the replace replaced main's data, and kept everything else, as had it begun after them
    table.refresh();
    validateSnapshot(null, table.currentSnapshot(), FILE_C);
    assertThat(table.snapshot(first)).isNotNull();
    assertThat(table.snapshot(concurrent)).isNotNull();
    assertThat(table.refs().get("branch").snapshotId()).isEqualTo(branchCommit);
    assertThat(table.refs().get("tag").snapshotId()).isEqualTo(first);
    assertThat(table.properties()).containsEntry(TableProperties.GC_ENABLED, "false");
  }

  @TestTemplate
  public void testReplaceTransactionWithConcurrentUpgrade() {
    assumeThat(formatVersion).isLessThan(TestHelpers.MAX_FORMAT_VERSION);
    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());
    replace.newAppend().appendFile(FILE_A).commit();

    // another writer upgrades the table: the replace wrote its files for the format it began with
    table
        .updateProperties()
        .set(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion + 1))
        .commit();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitFailedException.class)
        .hasMessage(
            "Cannot commit replace transaction: table test changed since it began and its "
                + "replacement would have another schema, partition spec, sort order or format");

    table.refresh();
    assertThat(table.ops().current().formatVersion()).isEqualTo(formatVersion + 1);
    assertThat(table.currentSnapshot()).isNull();
  }

  @TestTemplate
  public void testReplaceTransactionWithConcurrentSortOrder() {
    table.newAppend().appendFile(FILE_A).commit();
    long first = table.currentSnapshot().snapshotId();

    SortOrder requested = SortOrder.builderFor(table.schema()).asc("data").build();
    Transaction replace =
        TestTables.beginReplace(
            tableDir, "test", table.schema(), table.spec(), requested, ImmutableMap.of());
    replace.newAppend().appendFile(FILE_B).commit();

    // another writer sorts the table: rebuilt there, the replace's order would get another id
    // than the one its files were written with
    table.replaceSortOrder().asc("id").commit();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitFailedException.class)
        .hasMessageStartingWith("Cannot commit replace transaction: table test changed");

    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(first);
  }

  @TestTemplate
  public void testReplaceThatCommittedStandsWhenItsTableCannotLoadItsSnapshots() {
    // TestTables assigns sequential snapshot ids, which collide between the two writers
    table.updateProperties().set("random-snapshot-ids", "true").commit();
    table.newAppend().appendFile(FILE_A).commit();
    table.newAppend().appendFile(FILE_B).commit();

    // the replace's operations load the table lazily, as a REST catalog's refs mode loads it, and
    // once the replace committed, its snapshots beyond its refs' cannot be read
    boolean[] committed = {false};
    TestTables.TestTableOperations stored = new TestTables.TestTableOperations("test", tableDir);
    TableOperations lazy =
        new TableOperations() {
          private TableMetadata current = lazily(stored.current(), committed);

          @Override
          public TableMetadata current() {
            return current;
          }

          @Override
          public TableMetadata refresh() {
            this.current = lazily(stored.refresh(), committed);
            return current;
          }

          @Override
          public void commit(TableMetadata base, TableMetadata metadata) {
            if (base != current) {
              throw new CommitFailedException("Cannot commit changes based on stale metadata");
            }
            // the table stored keeps its snapshots: only the replace's own loads are lazy
            metadata.snapshots();
            stored.commit(stored.current(), metadata);
            committed[0] = true;
          }

          @Override
          public FileIO io() {
            return stored.io();
          }

          @Override
          public String metadataFileLocation(String fileName) {
            return stored.metadataFileLocation(fileName);
          }

          @Override
          public LocationProvider locationProvider() {
            return stored.locationProvider();
          }

          @Override
          public long newSnapshotId() {
            return stored.newSnapshotId();
          }
        };

    java.util.function.UnaryOperator<TableMetadata> replacement =
        base ->
            base.buildReplacement(
                table.schema(), table.spec(), SortOrder.unsorted(), base.location(), Map.of());
    Transaction replace =
        Transactions.replaceTableTransaction(
            "test",
            lazy,
            replacement.apply(lazy.current()),
            org.apache.iceberg.metrics.LoggingMetricsReporter.instance(),
            replacement);
    replace.newAppend().appendFile(FILE_C).commit();

    // another writer commits, so the replace rebuilds its replacement on the table it refreshes
    Table other = TestTables.load(tableDir, "test");
    other.newAppend().appendFile(FILE_D).commit();
    long concurrent = other.currentSnapshot().snapshotId();

    // its commit stands: what it cleans up after cannot fail it
    assertThatCode(replace::commitTransaction).doesNotThrowAnyException();
    table.refresh();
    validateSnapshot(null, table.currentSnapshot(), FILE_C);
    assertThat(table.snapshot(concurrent)).isNotNull();
  }

  /**
   * {@code loaded} with only its refs' snapshots, and the rest loaded when first asked for: read
   * until {@code failing} says otherwise, then failing as a read of a store that cannot be reached.
   */
  private static TableMetadata lazily(TableMetadata loaded, boolean[] failing) {
    if (loaded == null) {
      return null;
    }
    TableMetadata refs =
        TableMetadata.buildFrom(loaded)
            .withMetadataLocation(loaded.metadataFileLocation())
            .suppressHistoricalSnapshots()
            .build();
    return TableMetadata.buildFrom(refs)
        .withMetadataLocation(refs.metadataFileLocation())
        .setPreviousFileLocation(null)
        .setSnapshotsSupplier(
            () -> {
              if (failing[0]) {
                throw new RuntimeIOException("injected: snapshots unavailable");
              }
              return loaded.snapshots();
            })
        .discardChanges()
        .build();
  }

  @TestTemplate
  public void testReplaceTransactionThatCannotApplyAgain() {
    table.newAppend().appendFile(FILE_A).commit();
    long first = table.currentSnapshot().snapshotId();

    Transaction replace = TestTables.beginReplace(tableDir, "test", table.schema(), table.spec());
    replace.newAppend().appendFile(FILE_B).commit();
    // a schema update commits once, on the metadata it was created on
    replace.updateSchema().addColumn("extra", Types.IntegerType.get()).commit();

    table.updateProperties().set("concurrent", "true").commit();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitFailedException.class)
        .hasMessage(
            "Cannot commit replace transaction: table test changed since it began and the "
                + "transaction's updates cannot apply to it again");

    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(first);
    assertThat(table.properties()).containsEntry("concurrent", "true");
  }

  @TestTemplate
  public void testCreateOrReplaceTransactionWithConcurrentCreate() {
    // this table doesn't exist when the transaction begins
    String name = "test_concurrent_create";
    TableMetadata newTable =
        TableMetadata.newTableMetadata(
            SCHEMA,
            unpartitioned(),
            SortOrder.unsorted(),
            tableDir.toURI().toString(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)));
    Transaction replace =
        Transactions.createOrReplaceTableTransaction(
            name, new TestTables.TestTableOperations(name, tableDir), newTable);
    replace.newAppend().appendFile(FILE_A).commit();

    TestTables.TestTable created =
        TestTables.create(tableDir, name, SCHEMA, unpartitioned(), formatVersion);
    created.newAppend().appendFile(FILE_B).commit();
    String uuid = created.ops().current().uuid();
    long appended = created.currentSnapshot().snapshotId();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessage("Table already exists: %s", name);

    // the table another writer created is unchanged
    created.refresh();
    assertThat(created.ops().current().uuid()).isEqualTo(uuid);
    assertThat(created.snapshots()).hasSize(1);
    assertThat(created.currentSnapshot().snapshotId()).isEqualTo(appended);
  }

  @TestTemplate
  public void testReplaceToCreateAndAppend() throws IOException {
    // this table doesn't exist.
    Transaction replace = TestTables.beginReplace(tableDir, "test_append", SCHEMA, unpartitioned());

    assertThat(TestTables.readMetadata("test_append")).isNull();
    assertThat(TestTables.metadataVersion("test_append")).isNull();

    assertThat(replace.table()).isInstanceOf(BaseTransaction.TransactionTable.class);

    replace.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    assertThat(TestTables.readMetadata("test_append")).isNull();
    assertThat(TestTables.metadataVersion("test_append")).isNull();

    replace.commitTransaction();

    TableMetadata meta = TestTables.readMetadata("test_append");
    assertThat(meta).isNotNull();
    assertThat(TestTables.metadataVersion("test_append")).isEqualTo(0);
    assertThat(listManifestFiles(tableDir)).hasSize(1);

    assertThat(meta.schema().asStruct()).isEqualTo(assignFreshIds(SCHEMA).asStruct());
    assertThat(meta.spec()).isEqualTo(unpartitioned());
    assertThat(meta.snapshots()).hasSize(1);

    validateSnapshot(null, meta.currentSnapshot(), FILE_A, FILE_B);
  }

  @TestTemplate
  public void testReplaceTransactionWithUnknownState() {
    Schema newSchema =
        new Schema(
            required(4, "id", Types.IntegerType.get()),
            required(5, "data", Types.StringType.get()));

    Snapshot start = table.currentSnapshot();
    Schema schema = table.schema();

    table.newAppend().appendFile(FILE_A).commit();

    assertThat(version()).isEqualTo(1L);
    validateSnapshot(start, table.currentSnapshot(), FILE_A);

    TestTables.TestTableOperations ops =
        TestTables.opsWithCommitSucceedButStateUnknown(tableDir, "test");
    Transaction replace =
        TestTables.beginReplace(
            tableDir,
            "test",
            newSchema,
            unpartitioned(),
            SortOrder.unsorted(),
            ImmutableMap.of(),
            ops);

    replace.newAppend().appendFile(FILE_B).commit();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("datacenter on fire");

    table.refresh();

    assertThat(version()).isEqualTo(2L);
    assertThat(table.currentSnapshot()).isNotNull();
    assertThat(table.schema().asStruct()).isEqualTo(schema.asStruct());
    assertThat(countAllMetadataFiles(tableDir)).isEqualTo(4);
    validateSnapshot(null, table.currentSnapshot(), FILE_B);
  }

  @TestTemplate
  public void testCreateTransactionWithUnknownState() throws IOException {
    // this table doesn't exist.
    TestTables.TestTableOperations ops =
        TestTables.opsWithCommitSucceedButStateUnknown(tableDir, "test_append");
    Transaction replace =
        TestTables.beginReplace(
            tableDir,
            "test_append",
            SCHEMA,
            unpartitioned(),
            SortOrder.unsorted(),
            ImmutableMap.of(),
            ops);

    assertThat(TestTables.readMetadata("test_append")).isNull();
    assertThat(TestTables.metadataVersion("test_append")).isNull();

    assertThat(replace.table()).isInstanceOf(BaseTransaction.TransactionTable.class);

    replace.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    assertThat(TestTables.readMetadata("test_append")).isNull();
    assertThat(TestTables.metadataVersion("test_append")).isNull();

    assertThatThrownBy(replace::commitTransaction)
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("datacenter on fire");

    TableMetadata meta = TestTables.readMetadata("test_append");
    assertThat(meta).isNotNull();
    assertThat(TestTables.metadataVersion("test_append")).isEqualTo(0);
    assertThat(listManifestFiles(tableDir)).hasSize(1);
    assertThat(countAllMetadataFiles(tableDir)).isEqualTo(2);
    assertThat(meta.schema().asStruct()).isEqualTo(assignFreshIds(SCHEMA).asStruct());
    assertThat(meta.spec()).isEqualTo(unpartitioned());
    assertThat(meta.snapshots()).hasSize(1);

    validateSnapshot(null, meta.currentSnapshot(), FILE_A, FILE_B);
  }

  @TestTemplate
  public void testReplaceTransactionDropsColumnPropertiesOfDroppedColumns() {
    table
        .updateProperties()
        .set(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "full")
        .set(TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX + "id", "true")
        .set(TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX + "id", "true")
        .set(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "data", "counts")
        .commit();

    Schema newSchema =
        new Schema(
            required(1, "data", Types.StringType.get()),
            required(2, "other", Types.IntegerType.get()));
    Transaction replace = TestTables.beginReplace(tableDir, "test", newSchema, unpartitioned());
    replace.commitTransaction();

    table.refresh();
    assertThat(table.properties())
        .doesNotContainKeys(
            TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id",
            TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX + "id",
            TableProperties.PARQUET_COLUMN_STATS_ENABLED_PREFIX + "id")
        .containsEntry(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "data", "counts");

    // the metrics config names only columns the table has, so property updates still validate
    table.updateProperties().set("key", "value").commit();
    assertThat(table.properties()).containsEntry("key", "value");
  }

  @TestTemplate
  public void testReplaceTransactionRejectsMetricsModeOfMissingColumn() {
    Schema newSchema = new Schema(required(1, "data", Types.StringType.get()));

    assertThatThrownBy(
            () ->
                TestTables.beginReplace(
                    tableDir,
                    "test",
                    newSchema,
                    unpartitioned(),
                    SortOrder.unsorted(),
                    ImmutableMap.of(
                        TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "full")))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith(
            "Invalid metrics config, could not find column id from table prop "
                + "write.metadata.metrics.column.id in schema");
  }

  private static Schema assignFreshIds(Schema schema) {
    AtomicInteger lastColumnId = new AtomicInteger(0);
    return TypeUtil.assignFreshIds(schema, lastColumnId::incrementAndGet);
  }
}
