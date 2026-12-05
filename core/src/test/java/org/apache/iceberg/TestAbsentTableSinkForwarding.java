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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/**
 * A transaction that creates a table its catalog found absent, without looking it up ({@link
 * BaseMetastoreCatalog#createTransactionOfAbsentTable}), stages its snapshots' manifest lists as
 * the catalog's operations store them: through their {@link ManifestListSink} where they have one,
 * so that no list file is written, as a transaction on operations that read the table does.
 */
public class TestAbsentTableSinkForwarding {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()));

  private static final DataFile FILE_A =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-a.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(100)
          .build();

  private static final TableIdentifier TABLE = TableIdentifier.of("db", "t");

  @Test
  public void anAbsentTablesTransactionStagesItsListsThroughTheSink() {
    AbsentCatalog catalog = new AbsentCatalog(true);
    Transaction txn = catalog.createTransactionOfAbsentTable(catalog.buildTable(TABLE, SCHEMA));
    assertThat(((HasTableOperations) txn.table()).operations())
        .as("the transaction's operations offer the catalog's sink")
        .isInstanceOf(ManifestListSink.class);

    txn.newFastAppend().appendFile(FILE_A).commit();

    assertThat(catalog.staged).as("the append's list delta reached the sink").hasSize(1);
    assertThat(catalog.staged.get(0).added()).hasSize(1);
    assertThat(txn.table().currentSnapshot().manifestListLocation())
        .as("no list file for a snapshot the sink staged")
        .isNull();
  }

  @Test
  public void anAbsentTablesTransactionWithoutASinkWritesItsLists() {
    AbsentCatalog catalog = new AbsentCatalog(false);
    Transaction txn = catalog.createTransactionOfAbsentTable(catalog.buildTable(TABLE, SCHEMA));
    assertThat(((HasTableOperations) txn.table()).operations())
        .isNotInstanceOf(ManifestListSink.class);

    txn.newFastAppend().appendFile(FILE_A).commit();

    assertThat(catalog.staged).isEmpty();
    assertThat(txn.table().currentSnapshot().manifestListLocation()).isNotNull();
  }

  /** A catalog whose operations hold no table, creates found absent unread, and maybe a sink. */
  private static final class AbsentCatalog extends BaseMetastoreCatalog {
    private final boolean sink;
    private final FileIO io = new InMemoryFileIO();
    private final List<ManifestListSink.ManifestListDelta> staged = Lists.newArrayList();

    private AbsentCatalog(boolean sink) {
      this.sink = sink;
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier identifier) {
      return sink ? new SinkOperations(io, staged) : new EmptyOperations(io);
    }

    @Override
    protected String defaultWarehouseLocation(TableIdentifier identifier) {
      return "mem://warehouse/" + identifier.name();
    }

    @Override
    protected boolean createsAbsentTablesUnread() {
      return true;
    }

    @Override
    public List<TableIdentifier> listTables(Namespace namespace) {
      return List.of();
    }

    @Override
    public boolean dropTable(TableIdentifier identifier, boolean purge) {
      return false;
    }

    @Override
    public void renameTable(TableIdentifier from, TableIdentifier to) {
      throw new UnsupportedOperationException();
    }
  }

  /** Operations on no table: nothing to read, commits dropped. */
  private static class EmptyOperations implements TableOperations {
    private final FileIO io;

    private EmptyOperations(FileIO io) {
      this.io = io;
    }

    @Override
    public TableMetadata current() {
      return null;
    }

    @Override
    public TableMetadata refresh() {
      return null;
    }

    @Override
    public void commit(TableMetadata base, TableMetadata metadata) {}

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return "mem://warehouse/t/metadata/" + fileName;
    }

    @Override
    public LocationProvider locationProvider() {
      return LocationProviders.locationsFor("mem://warehouse/t", Map.of());
    }
  }

  /** {@link EmptyOperations} that take manifest list deltas, keeping each. */
  private static final class SinkOperations extends EmptyOperations implements ManifestListSink {
    private final List<ManifestListSink.ManifestListDelta> staged;

    private SinkOperations(FileIO io, List<ManifestListSink.ManifestListDelta> staged) {
      super(io);
      this.staged = staged;
    }

    @Override
    public void stageManifestListDelta(
        long sequenceNumber,
        long snapshotId,
        Long parentSnapshotId,
        Long nextRowId,
        ManifestListSink.ManifestListDelta delta,
        Long nextRowIdAfter) {
      staged.add(delta);
    }
  }
}
