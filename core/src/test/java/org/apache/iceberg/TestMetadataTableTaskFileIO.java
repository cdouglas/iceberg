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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A metadata-table task rebuilt from JSON (as Flink ships each split of a metadata table) reads
 * with a FileIO loaded for it alone, which nothing else knows of: a read of its rows must close the
 * FileIO it loaded, whether the rows were read or failed to open, and a task whose rows are never
 * read must load none. A task planned in the process reads with its table's FileIO, which it must
 * leave open.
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
      assertThat(read(rebuild(task))).as("rows of %s", type).isPositive();
      tasks++;
    }

    assertThat(tasks).isPositive();
    assertThat(TrackedFileIO.LOADED).as("FileIOs a read loaded").hasSize(tasks);
    assertAllClosed(type);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskClosesItsFileIOWithItsRows(MetadataTableType type) throws IOException {
    for (FileScanTask task : plan(type)) {
      try (CloseableIterable<StructLike> rows = rebuild(task).rows()) {
        // takes an iterator of the rows, which it leaves open
        assertThat(rows).isNotEmpty();
      }
    }

    assertThat(TrackedFileIO.LOADED).isNotEmpty();
    assertAllClosed(type);
  }

  /** A split whose read failed on an earlier task, or whose job was cancelled, reads no more. */
  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskWhoseRowsAreNeverReadLoadsNoFileIO(MetadataTableType type)
      throws IOException {
    for (FileScanTask task : plan(type)) {
      rebuild(task);
    }

    assertThat(TrackedFileIO.LOADED).as("FileIOs rebuilt %s tasks loaded", type).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskClosesItsFileIOWhenItsRowsFailToOpen(MetadataTableType type)
      throws IOException {
    for (FileScanTask task : plan(type)) {
      DataTask rebuilt = rebuild(task);
      // the manifest (or manifest list) the task reads
      table.io().deleteFile(task.file().location());
      assertThatThrownBy(() -> read(rebuilt)).isInstanceOf(NotFoundException.class);
    }

    assertThat(TrackedFileIO.LOADED).isNotEmpty();
    assertAllClosed(type);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskReadsWithAFileIOOfItsOwnEachTime(MetadataTableType type)
      throws IOException {
    for (FileScanTask task : plan(type)) {
      DataTask rebuilt = rebuild(task);
      int rows = read(rebuilt);
      assertThat(read(rebuilt)).as("rows of %s read again", type).isEqualTo(rows);
    }

    assertThat(TrackedFileIO.LOADED).hasSize(2 * plan(type).size());
    assertAllClosed(type);
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES", "ALL_MANIFESTS"})
  public void rebuiltTaskWritesTheFileIOItWasReadFrom(MetadataTableType type) throws IOException {
    for (FileScanTask task : plan(type)) {
      String json = trackedJson(task);
      assertThat(ScanTaskParser.toJson(ScanTaskParser.fromJson(json, true))).isEqualTo(json);
    }

    assertThat(TrackedFileIO.LOADED).isEmpty();
  }

  @Test
  public void rebuiltAllManifestsTaskClosesTheFileIOItsFileLoads() throws IOException {
    for (FileScanTask task : plan(MetadataTableType.ALL_MANIFESTS)) {
      assertThat(rebuild(task).file().location()).isEqualTo(task.file().location());
    }

    assertThat(TrackedFileIO.LOADED).isNotEmpty();
    assertAllClosed(MetadataTableType.ALL_MANIFESTS);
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
    assertThat(TrackedFileIO.LOADED).isEmpty();
  }

  private List<FileScanTask> plan(MetadataTableType type) throws IOException {
    Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
    try (CloseableIterable<FileScanTask> tasks = metadataTable.newScan().planFiles()) {
      return org.apache.iceberg.relocated.com.google.common.collect.Lists.newArrayList(tasks);
    }
  }

  /** The task's JSON, naming a FileIO that tracks its instances. */
  private static String trackedJson(FileScanTask task) {
    return ScanTaskParser.toJson(task)
        .replace(
            '"' + InMemoryFileIO.class.getName() + '"', '"' + TrackedFileIO.class.getName() + '"');
  }

  /** The task rebuilt from its JSON, naming a FileIO that tracks its instances. */
  private static DataTask rebuild(FileScanTask task) {
    return ScanTaskParser.fromJson(trackedJson(task), true).asDataTask();
  }

  /** Reads the task's rows as Flink's reader does, through an iterator it closes. */
  private static int read(DataTask task) throws IOException {
    int rows = 0;
    try (CloseableIterator<StructLike> it =
        CloseableIterable.transform(task.rows(), row -> row).iterator()) {
      while (it.hasNext()) {
        it.next();
        rows++;
      }
    }

    return rows;
  }

  private static void assertAllClosed(MetadataTableType type) {
    assertThat(TrackedFileIO.LOADED)
        .as("the FileIOs rebuilt %s tasks loaded", type)
        .allMatch(InMemoryFileIO::isClosed);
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
