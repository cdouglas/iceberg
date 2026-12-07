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

import static org.apache.iceberg.SnapshotSummary.PUBLISHED_WAP_ID_PROP;
import static org.apache.iceberg.avro.AvroTestHelpers.readAvroCodec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(ParameterizedTestExtension.class)
public class TestSnapshotProducer extends TestBase {

  @Test
  public void testManifestFileGroupSize() {
    assertManifestWriterCount(
        4 /* worker pool size */,
        100 /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count is small");

    assertManifestWriterCount(
        4 /* worker pool size */,
        SnapshotProducer.MIN_FILE_GROUP_SIZE /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count matches min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        SnapshotProducer.MIN_FILE_GROUP_SIZE + 1 /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count is slightly above min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        (int) (1.25 * SnapshotProducer.MIN_FILE_GROUP_SIZE) /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer when file count is < 1.5 * min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        (int) (1.5 * SnapshotProducer.MIN_FILE_GROUP_SIZE) /* file count */,
        2 /* manifest writer count */,
        "Must use 2 writers when file count is >= 1.5 * min group size");

    assertManifestWriterCount(
        3 /* worker pool size */,
        100 * SnapshotProducer.MIN_FILE_GROUP_SIZE /* file count */,
        3 /* manifest writer count */,
        "Must limit parallelism to worker pool size when file count is large");

    assertManifestWriterCount(
        32 /* worker pool size */,
        5 * SnapshotProducer.MIN_FILE_GROUP_SIZE /* file count */,
        5 /* manifest writer count */,
        "Must limit parallelism to avoid tiny manifests");
  }

  private void assertManifestWriterCount(
      int workerPoolSize, int fileCount, int expectedManifestWriterCount, String errMsg) {
    int writerCount = SnapshotProducer.manifestWriterCount(workerPoolSize, fileCount);
    assertThat(writerCount).as(errMsg).isEqualTo(expectedManifestWriterCount);
  }

  /**
   * Table operations over {@code ops} that let a commit's first attempt stage on {@link
   * TableOperations#current()}, which is {@code held} until a refresh, and record each {@code
   * refresh} and {@code canStageOnCurrent} in {@code calls}.
   */
  private static TableOperations staging(
      TestTables.TestTableOperations ops, TableMetadata held, List<String> calls) {
    return new TableOperations() {
      private TableMetadata current = held;

      @Override
      public TableMetadata current() {
        return current;
      }

      @Override
      public TableMetadata refresh() {
        calls.add("refresh");
        this.current = ops.refresh();
        return current;
      }

      @Override
      public boolean canStageOnCurrent() {
        calls.add("canStageOnCurrent");
        return true;
      }

      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        ops.commit(base, metadata);
        this.current = ops.current();
      }

      @Override
      public FileIO io() {
        return ops.io();
      }

      @Override
      public String metadataFileLocation(String fileName) {
        return ops.metadataFileLocation(fileName);
      }

      @Override
      public LocationProvider locationProvider() {
        return ops.locationProvider();
      }

      @Override
      public long newSnapshotId() {
        return ops.newSnapshotId();
      }
    };
  }

  /**
   * A commit's first attempt stages on the table as its operations hold it where they allow it
   * ({@link TableOperations#canStageOnCurrent}); each retry refreshes, as an apply() outside a
   * commit does.
   */
  @TestTemplate
  public void testFirstAttemptStagesOnCurrentWhereItsOperationsAllowIt() {
    table.newFastAppend().appendFile(FILE_A).commit();
    TestTables.TestTableOperations ops = table.ops();
    List<String> calls = Lists.newArrayList();

    new FastAppend(table.name(), staging(ops, ops.current(), calls)).appendFile(FILE_B).commit();
    assertThat(calls).containsExactly("canStageOnCurrent");

    calls.clear();
    ops.failCommits(1);
    new FastAppend(table.name(), staging(ops, ops.current(), calls)).appendFile(FILE_C).commit();
    assertThat(calls).containsExactly("canStageOnCurrent", "refresh");

    calls.clear();
    new FastAppend(table.name(), staging(ops, ops.current(), calls)).appendFile(FILE_D).apply();
    assertThat(calls).containsExactly("refresh");

    table.refresh();
    assertThat(table.snapshots()).hasSize(3);
  }

  /**
   * A first attempt staged on the table as its operations hold it, which fails as it applies its
   * changes there (here a delete, which must find its file, of a file the held version does not
   * have yet), is applied again on a refresh, as a first attempt that refreshed would have been.
   */
  @TestTemplate
  public void testFirstAttemptThatFailsOnCurrentIsAppliedAgainOnARefresh() {
    table.newFastAppend().appendFile(FILE_A).commit();
    TestTables.TestTableOperations ops = table.ops();
    TableMetadata held = ops.current();
    table.newFastAppend().appendFile(FILE_B).commit();
    List<String> calls = Lists.newArrayList();

    new StreamingDelete(table.name(), staging(ops, held, calls))
        .deleteFile(FILE_B)
        .validateFilesExist()
        .commit();
    assertThat(calls).containsExactly("canStageOnCurrent", "refresh");

    table.refresh();
    assertThat(table.snapshots()).hasSize(3);
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.DELETE);
    assertThat(table.currentSnapshot().summary())
        .containsEntry(SnapshotSummary.DELETED_FILES_PROP, "1")
        .containsEntry(SnapshotSummary.TOTAL_DATA_FILES_PROP, "1");
  }

  @TestTemplate
  public void testCommitValidationPreventsCommit() throws IOException {
    table.newAppend().commit();
    String validationMessage = "Validation force failed";

    // Create a CommitValidator that will reject commits
    SnapshotAncestryValidator validator =
        new SnapshotAncestryValidator() {
          @Override
          public boolean validate(Iterable<Snapshot> baseSnapshots) {
            return false;
          }

          @Nonnull
          @Override
          public String errorMessage() {
            return validationMessage;
          }
        };

    // Test that the validator rejects commit
    AppendFiles append1 = table.newAppend().validateWith(validator).appendFile(FILE_A);
    assertThatThrownBy(append1::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessage("Snapshot ancestry validation failed: " + validationMessage);

    // Verify the file was not committed
    assertThat(table.currentSnapshot().allManifests(table.io())).hasSize(0);
  }

  @TestTemplate
  public void testCommitValidationWithCustomSummaryProperties() throws IOException {
    String wapId = "wap-12345-staging-audit";

    // Create a validator that checks custom summary properties
    SnapshotAncestryValidator customPropertyValidator =
        baseSnapshots -> {
          List<String> publishedWapIds =
              Streams.stream(baseSnapshots)
                  .filter(snapshot -> snapshot.summary().containsKey(PUBLISHED_WAP_ID_PROP))
                  .map(snapshot -> snapshot.summary().get(PUBLISHED_WAP_ID_PROP))
                  .collect(Collectors.toList());

          return !publishedWapIds.contains(wapId);
        };

    // Add a file with and set a published WAP id
    table
        .newFastAppend()
        .validateWith(customPropertyValidator)
        .appendFile(FILE_A)
        .set(PUBLISHED_WAP_ID_PROP, wapId)
        .commit();

    // Verify the current state of the table
    assertThat(table.currentSnapshot().summary().get(PUBLISHED_WAP_ID_PROP)).isEqualTo(wapId);

    // Attempt to add the same published WAP id
    AppendFiles append2 =
        table
            .newFastAppend()
            .validateWith(customPropertyValidator)
            .appendFile(FILE_A)
            .set(PUBLISHED_WAP_ID_PROP, wapId);

    assertThatThrownBy(append2::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Snapshot ancestry validation failed");

    // Verify the table wasn't updated
    assertThat(table.snapshots()).hasSize(1);
  }

  @TestTemplate
  public void manifestNotCleanedUpWhenSnapshotNotLoadableAfterCommit() {
    // Uses a custom TableOps that returns stale metadata (without the new snapshot) on the
    // first refresh() after commit, simulating eventual consistency. Verifies that commit succeeds
    // and that the committed data is visible once the table is refreshed again
    String tableName = "stale-table-on-first-refresh";
    TestTables.TestTableOperations ops = opsWithStaleRefreshAfterCommit(tableName, tableDir);
    TestTables.TestTable tableWithStaleRefresh =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);

    // the first refresh() after the commit will return stale metadata (without this snapshot), so
    // SnapshotProducer will skip cleanup to avoid accidentally deleting files that are part of the
    // committed snapshot but commit still succeeds
    tableWithStaleRefresh.newAppend().appendFile(FILE_A).commit();

    // Refresh again to get the real metadata; the snapshot must be visible now
    tableWithStaleRefresh.ops().refresh();
    Snapshot snapshot = tableWithStaleRefresh.currentSnapshot();
    assertThat(snapshot)
        .as("Committed snapshot must be visible after refresh (eventual consistency resolved)")
        .isNotNull();

    File metadata = Paths.get(tableDir.getPath(), "metadata").toFile();
    assertThat(snapshot.allManifests(tableWithStaleRefresh.io()))
        .isNotEmpty()
        .allSatisfy(
            manifest -> assertThat(metadata.listFiles()).contains(new File(manifest.path())));
  }

  @TestTemplate
  public void committedSnapshotFoundWithoutRefreshWhenCommitLeavesItCurrent() {
    // Operations whose commit leaves the table as committed current (as REST's take the metadata
    // the commit returns) are not refreshed after the commit: only apply() refreshes
    String tableName = "committed-current";
    int[] refreshes = {0};
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          private boolean committing = false;

          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            // the test operations refresh within their commit, to check the base
            committing = true;
            try {
              super.commit(base, updatedMetadata);
            } finally {
              committing = false;
            }
          }

          @Override
          public TableMetadata refresh() {
            if (!committing) {
              refreshes[0] += 1;
            }
            return super.refresh();
          }
        };
    TestTables.TestTable table =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    refreshes[0] = 0;

    table.newFastAppend().appendFile(FILE_A).commit();

    assertThat(refreshes[0]).isEqualTo(1);
    Snapshot snapshot = table.currentSnapshot();
    File metadata = Paths.get(tableDir.getPath(), "metadata").toFile();
    assertThat(snapshot.allManifests(table.io()))
        .isNotEmpty()
        .allSatisfy(
            manifest -> assertThat(metadata.listFiles()).contains(new File(manifest.path())));
  }

  /**
   * Creates a TableOperations that returns stale metadata (without the newly committed snapshot) on
   * the first refresh() after a commit. This simulates eventual consistency where the committed
   * snapshot is not yet visible. Used to verify that when the snapshot cannot be loaded after
   * commit, cleanup is skipped to avoid accidentally deleting files that are part of the committed
   * snapshot.
   */
  private static TestTables.TestTableOperations opsWithStaleRefreshAfterCommit(
      String name, File location) {
    return new TestTables.TestTableOperations(name, location) {
      private TableMetadata metadataToReturnOnNextRefresh;

      @Override
      public void commit(TableMetadata base, TableMetadata updatedMetadata) {
        super.commit(base, updatedMetadata);
        if (base != null) {
          // as a metastore catalog's operations do, leave the table to the next refresh, and
          // return stale metadata on the first refresh() call
          this.current = base;
          this.metadataToReturnOnNextRefresh = base;
        }
      }

      @Override
      public TableMetadata refresh() {
        if (metadataToReturnOnNextRefresh != null) {
          this.current = metadataToReturnOnNextRefresh;
          this.metadataToReturnOnNextRefresh = null;
          return current;
        }

        return super.refresh();
      }
    };
  }

  @TestTemplate
  public void testDefaultAvroManifestCompression() throws IOException {
    assumeThat(formatVersion)
        .as("V4 uses Parquet manifests by default; Avro codec checks do not apply")
        .isLessThan(TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS);

    table.newFastAppend().appendFile(FILE_A).commit();

    ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
    assertThat(readAvroCodec(new File(manifest.path()))).isEqualTo("deflate");
  }

  @TestTemplate
  public void testAvroManifestCompressionFromTableProperty() throws IOException {
    assumeThat(formatVersion)
        .as("V4 uses Parquet manifests by default; Avro codec checks do not apply")
        .isLessThan(TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS);

    table.updateProperties().set(TableProperties.MANIFEST_COMPRESSION, "snappy").commit();

    table.newFastAppend().appendFile(FILE_A).commit();

    ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
    assertThat(readAvroCodec(new File(manifest.path()))).isEqualTo("snappy");
  }

  @TestTemplate
  public void testWriteManifestsWithNullExecutorThrows() {
    assertThatThrownBy(() -> table.newAppend().writeManifestsWith(null, 4))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Executor service cannot be null");
  }

  @TestTemplate
  public void testWriteManifestsWithInvalidParallelismThrows() {
    ExecutorService executor = Executors.newFixedThreadPool(4);
    try {
      assertThatThrownBy(() -> table.newAppend().writeManifestsWith(executor, 0))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Parallelism must be greater than 0");
      assertThatThrownBy(() -> table.newAppend().writeManifestsWith(executor, -1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Parallelism must be greater than 0");
    } finally {
      executor.shutdownNow();
    }
  }
}
