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

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Timeout;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * A commit's metadata build on a table with a history of {@code numSnapshots} snapshots, each of
 * them once current: {@code TableMetadata.buildFrom(base).setBranchSnapshot(snapshot,
 * "main").build()}.
 *
 * <p>{@link #commitOnNewest} commits each batch's snapshot on the table the batch committed before
 * it, as a writer committing to the table does: it builds the commit's metadata, then the table as
 * the catalog holds it once committed (its metadata file's location, no pending changes), as JDBC's
 * table operations do. {@link #commitOnSameBase} builds every commit of a batch from the same base,
 * as writers racing for one version do. Each iteration starts from a base made by the constructor,
 * as a catalog loads one. With {@code lazy} the base holds only the current snapshot and loads the
 * rest from a supplier, as a REST catalog's refs mode loads a table.
 *
 * <p>To run this benchmark: <code>
 *   ./gradlew :iceberg-core:jmh -PjmhIncludeRegex=TableMetadataBuildBenchmark
 * </code>
 */
@Fork(1)
@State(Scope.Thread)
@Warmup(iterations = 20, batchSize = 100)
@Measurement(iterations = 30, batchSize = 100)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Timeout(time = 10, timeUnit = TimeUnit.MINUTES)
public class TableMetadataBuildBenchmark {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), required(2, "data", Types.StringType.get()));
  private static final Map<String, String> SUMMARY =
      ImmutableMap.of(
          "added-data-files", "1",
          "added-records", "100",
          "added-files-size", "4096",
          "changed-partition-count", "1",
          "total-records", "1000",
          "total-files-size", "40960",
          "total-data-files", "10",
          "total-delete-files", "0",
          "total-position-deletes", "0",
          "total-equality-deletes", "0");

  @Param({"100", "1000", "10000", "100000"})
  private int numSnapshots;

  @Param({"false", "true"})
  private boolean lazy;

  private TableMetadata empty;
  private List<Snapshot> history;
  private List<HistoryEntry> historyLog;
  private TableMetadata base;
  private TableMetadata current;
  private long nextId;

  @Setup(Level.Trial)
  public void setupHistory() {
    this.empty =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            "s3://bucket/warehouse/db/table",
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "2"));
    List<Snapshot> snapshots = Lists.newArrayListWithExpectedSize(numSnapshots);
    List<HistoryEntry> log = Lists.newArrayListWithExpectedSize(numSnapshots);
    long start = System.currentTimeMillis() - numSnapshots * 1000L;
    for (int i = 1; i <= numSnapshots; i += 1) {
      Snapshot snapshot = snapshot(i, i > 1 ? (long) i - 1 : null, start + i * 1000L);
      snapshots.add(snapshot);
      log.add(new TableMetadata.SnapshotLogEntry(snapshot.timestampMillis(), i));
    }

    this.history = ImmutableList.copyOf(snapshots);
    this.historyLog = ImmutableList.copyOf(log);
  }

  @Setup(Level.Iteration)
  public void setupBase() {
    Snapshot last = history.get(numSnapshots - 1);
    List<Snapshot> loaded = lazy ? ImmutableList.of(last) : history;
    List<Snapshot> all = history;
    this.base =
        new TableMetadata(
            "s3://bucket/warehouse/db/table/metadata/v1.metadata.json",
            empty.formatVersion(),
            empty.uuid(),
            empty.location(),
            numSnapshots,
            last.timestampMillis(),
            empty.lastColumnId(),
            empty.currentSchemaId(),
            empty.schemas(),
            empty.defaultSpecId(),
            empty.specs(),
            empty.lastAssignedPartitionId(),
            empty.defaultSortOrderId(),
            empty.sortOrders(),
            empty.properties(),
            last.snapshotId(),
            loaded,
            lazy ? () -> all : null,
            historyLog,
            ImmutableList.of(),
            ImmutableMap.of(
                SnapshotRef.MAIN_BRANCH, SnapshotRef.branchBuilder(last.snapshotId()).build()),
            ImmutableList.of(),
            ImmutableList.of(),
            0L,
            ImmutableList.of(),
            ImmutableList.of());
    this.current = base;
    this.nextId = numSnapshots + 1L;
  }

  @Benchmark
  public void commitOnNewest(Blackhole blackhole) {
    Snapshot snapshot = snapshot(nextId, current.currentSnapshot().snapshotId(), now());
    TableMetadata committed =
        TableMetadata.buildFrom(current).setBranchSnapshot(snapshot, "main").build();
    this.current =
        TableMetadata.buildFrom(committed)
            .withMetadataLocation(
                "s3://bucket/warehouse/db/table/metadata/v" + nextId + ".metadata.json")
            .discardChanges()
            .build();
    this.nextId += 1;
    blackhole.consume(current);
  }

  @Benchmark
  public void commitOnSameBase(Blackhole blackhole) {
    Snapshot snapshot =
        new BaseSnapshot(
            base.lastSequenceNumber() + 1,
            nextId,
            base.currentSnapshot().snapshotId(),
            now(),
            DataOperations.APPEND,
            SUMMARY,
            SCHEMA.schemaId(),
            "s3://bucket/warehouse/db/table/metadata/snap-" + nextId + ".avro",
            null,
            null,
            null);
    this.nextId += 1;
    blackhole.consume(TableMetadata.buildFrom(base).setBranchSnapshot(snapshot, "main").build());
  }

  private long now() {
    return current.lastUpdatedMillis() + 1;
  }

  private static Snapshot snapshot(long id, Long parentId, long timestampMillis) {
    return new BaseSnapshot(
        id,
        id,
        parentId,
        timestampMillis,
        DataOperations.APPEND,
        SUMMARY,
        SCHEMA.schemaId(),
        "s3://bucket/warehouse/db/table/metadata/snap-" + id + ".avro",
        null,
        null,
        null);
  }
}
