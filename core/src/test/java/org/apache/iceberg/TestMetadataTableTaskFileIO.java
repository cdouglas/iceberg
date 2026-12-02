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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A metadata-table task rebuilt from JSON (as Flink ships each split of a metadata table) holds a
 * FileIO its parser loaded for it alone, which it must close once its rows are read; a task planned
 * in the process reads with its table's FileIO, which it must leave open.
 */
public class TestMetadataTableTaskFileIO {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()), required(2, "data", Types.StringType.get()));

  private Table table;

  @BeforeEach
  public void createTable() {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("memory", ImmutableMap.of());
    catalog.createNamespace(Namespace.of("ns"));
    table = catalog.createTable(TableIdentifier.of("ns", "t"), SCHEMA);
    for (int i = 0; i < 2; i++) {
      table
          .newFastAppend()
          .appendFile(
              DataFiles.builder(PartitionSpec.unpartitioned())
                  .withPath("/path/to/data-" + i + ".parquet")
                  .withFileSizeInBytes(10)
                  .withRecordCount(1)
                  .build())
          .commit();
    }
    TrackedFileIO.LOADED.clear();
  }

  /** As Flink's reader reads a split: an iterator of the rows, closed when it is done. */
  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskClosesItsFileIOWithItsRowsIterator(MetadataTableType type)
      throws IOException {
    int tasks = 0;
    for (FileScanTask task : plan(type)) {
      DataTask rebuilt = rebuild(task);
      TrackedFileIO io = TrackedFileIO.LOADED.get(TrackedFileIO.LOADED.size() - 1);
      int rows = 0;
      try (CloseableIterator<StructLike> it =
          CloseableIterable.transform(rebuilt.rows(), row -> row).iterator()) {
        while (it.hasNext()) {
          it.next();
          rows++;
        }
      }

      assertThat(rows).as("rows of %s", type).isPositive();
      assertThat(io.isClosed()).as("the FileIO a rebuilt %s task loaded", type).isTrue();
      tasks++;
    }

    assertThat(tasks).isPositive();
    assertThat(TrackedFileIO.LOADED).hasSize(tasks);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskClosesItsFileIOWithItsRows(MetadataTableType type) throws IOException {
    for (FileScanTask task : plan(type)) {
      DataTask rebuilt = rebuild(task);
      TrackedFileIO io = TrackedFileIO.LOADED.get(TrackedFileIO.LOADED.size() - 1);
      try (CloseableIterable<StructLike> rows = rebuilt.rows()) {
        assertThat(rows).isNotEmpty();
      }

      assertThat(io.isClosed()).as("the FileIO a rebuilt %s task loaded", type).isTrue();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void plannedTaskLeavesItsTablesFileIOOpen(MetadataTableType type) throws IOException {
    for (FileScanTask task : plan(type)) {
      try (CloseableIterator<StructLike> it = task.asDataTask().rows().iterator()) {
        assertThat(it.hasNext()).isTrue();
      }
    }

    assertThat(((InMemoryFileIO) table.io()).isClosed()).isFalse();
  }

  private List<FileScanTask> plan(MetadataTableType type) throws IOException {
    Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
    try (CloseableIterable<FileScanTask> tasks = metadataTable.newScan().planFiles()) {
      return org.apache.iceberg.relocated.com.google.common.collect.Lists.newArrayList(tasks);
    }
  }

  /** The task rebuilt from its JSON, naming a FileIO that tracks its instances. */
  private static DataTask rebuild(FileScanTask task) {
    String json =
        ScanTaskParser.toJson(task)
            .replace(
                '"' + InMemoryFileIO.class.getName() + '"',
                '"' + TrackedFileIO.class.getName() + '"');
    return ScanTaskParser.fromJson(json, true).asDataTask();
  }

  /** The tables' in-memory FileIO, recording each instance loaded by name. */
  public static class TrackedFileIO extends InMemoryFileIO {
    static final List<TrackedFileIO> LOADED = new CopyOnWriteArrayList<>();

    @Override
    public void initialize(Map<String, String> properties) {
      super.initialize(properties);
      LOADED.add(this);
    }
  }
}
