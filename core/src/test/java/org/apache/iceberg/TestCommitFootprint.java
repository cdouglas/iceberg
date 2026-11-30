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

import java.io.File;
import java.nio.file.Path;
import java.util.function.Consumer;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The footprint each producer's inline snapshot carries ({@link CommitFootprint}). */
public class TestCommitFootprint {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()));

  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).build();
  private static final PartitionSpec BY_DATA =
      PartitionSpec.builderFor(SCHEMA).identity("data").build();

  @TempDir Path dir;

  private int nextFile = 0;

  private DataFile newFile() {
    return DataFiles.builder(SPEC)
        .withPath("/path/to/data-" + nextFile++ + ".parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  /** A data file of {@link #BY_DATA} in partition {@code data}. */
  private DataFile newFile(String data) {
    return DataFiles.builder(BY_DATA)
        .withPath("/path/to/data-" + nextFile++ + ".parquet")
        .withPartitionPath("data=" + data)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  /** The footprint of the snapshot {@code commit} commits to a table that inlines its lists. */
  private CommitFootprint footprint(int formatVersion, Consumer<Table> commit) {
    return footprint(formatVersion, SPEC, commit);
  }

  /**
   * The footprint of the snapshot {@code commit} commits to a table of {@code spec} that inlines
   * its lists, after an append (of a file in partition {@code a}, if partitioned).
   */
  private CommitFootprint footprint(int formatVersion, PartitionSpec spec, Consumer<Table> commit) {
    File tableDir = dir.resolve("table-" + nextFile++).toFile();
    assertThat(tableDir.mkdir()).isTrue();
    TestTables.TestTable table = TestTables.create(tableDir, "t", SCHEMA, spec, formatVersion);
    try {
      Table inline = new BaseTable(new TestManifestListSink.CapturingOps(table.operations()), "t");
      inline.newFastAppend().appendFile(spec.isPartitioned() ? newFile("a") : newFile()).commit();
      commit.accept(inline);
      Snapshot snapshot = inline.currentSnapshot();
      assertThat(snapshot).isInstanceOf(InlineSnapshot.class);
      return ((InlineSnapshot) snapshot).footprint();
    } finally {
      TestTables.clearTables();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void appendsThatValidateNothingAreBlind(int formatVersion) {
    assertThat(footprint(formatVersion, t -> t.newFastAppend().appendFile(newFile()).commit()))
        .isEqualTo(CommitFootprint.BLIND);
    assertThat(footprint(formatVersion, t -> t.newAppend().appendFile(newFile()).commit()))
        .isEqualTo(CommitFootprint.BLIND);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void anAppendWithAnAncestryValidatorIsOpaque(int formatVersion) {
    SnapshotAncestryValidator validator =
        new SnapshotAncestryValidator() {
          @Override
          public boolean validate(Iterable<Snapshot> ancestors) {
            return true;
          }

          @Override
          public String errorMessage() {
            return "never";
          }
        };
    assertThat(
            footprint(
                formatVersion,
                t -> t.newFastAppend().appendFile(newFile()).validateWith(validator).commit()))
        .isEqualTo(CommitFootprint.OPAQUE);
    assertThat(
            footprint(
                formatVersion,
                t -> t.newAppend().appendFile(newFile()).validateWith(validator).commit()))
        .isEqualTo(CommitFootprint.OPAQUE);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void aRowFilterDeleteChecksWhatItsRetryDeletesAfresh(int formatVersion) {
    CommitFootprint footprint =
        footprint(
            formatVersion,
            t -> t.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()).commit());
    assertThat(footprint.kind()).isEqualTo(CommitFootprint.Kind.VALIDATED);
    assertThat(footprint.checks())
        .extracting(CommitFootprint.Check::kind)
        .containsExactlyInAnyOrder(
            CommitFootprint.Check.Kind.NO_DATA_ADDED, CommitFootprint.Check.Kind.NO_DELETES_ADDED);
    assertThat(footprint.checks())
        .allSatisfy(
            check -> assertThat(check.scope().filter()).isEqualTo(Expressions.alwaysTrue()));
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void anOverwriteChecksWhatItValidates(int formatVersion) {
    CommitFootprint footprint =
        footprint(
            formatVersion,
            t ->
                t.newOverwrite()
                    .overwriteByRowFilter(Expressions.alwaysTrue())
                    .addFile(newFile())
                    .validateFromSnapshot(t.currentSnapshot().snapshotId())
                    .conflictDetectionFilter(Expressions.equal("id", 1))
                    .validateNoConflictingData()
                    .validateNoConflictingDeletes()
                    .commit());
    assertThat(footprint.kind()).isEqualTo(CommitFootprint.Kind.VALIDATED);
    // its validations, then the filter its retry deletes by afresh
    assertThat(footprint.checks())
        .extracting(CommitFootprint.Check::kind)
        .containsExactly(
            CommitFootprint.Check.Kind.NO_DATA_ADDED,
            CommitFootprint.Check.Kind.NO_DELETES_ADDED,
            CommitFootprint.Check.Kind.NO_DATA_REMOVED,
            CommitFootprint.Check.Kind.NO_DATA_ADDED,
            CommitFootprint.Check.Kind.NO_DELETES_ADDED);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void anOverwriteThatValidatesTheFilterItDeletesByChecksEachOnce(int formatVersion) {
    CommitFootprint footprint =
        footprint(
            formatVersion,
            BY_DATA,
            t ->
                t.newOverwrite()
                    .overwriteByRowFilter(Expressions.equal("data", "a"))
                    .addFile(newFile("a"))
                    .validateFromSnapshot(t.currentSnapshot().snapshotId())
                    .conflictDetectionFilter(Expressions.equal("data", "a"))
                    .validateNoConflictingData()
                    .validateNoConflictingDeletes()
                    .commit());
    // the delete's checks are its validation's first two
    assertThat(footprint.checks())
        .extracting(CommitFootprint.Check::kind)
        .containsExactly(
            CommitFootprint.Check.Kind.NO_DATA_ADDED,
            CommitFootprint.Check.Kind.NO_DELETES_ADDED,
            CommitFootprint.Check.Kind.NO_DATA_REMOVED);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void aRewriteNamesEachPartitionOfItsFilesOnce(int formatVersion) {
    DataFile a1 = newFile("a");
    DataFile a2 = newFile("a");
    DataFile b1 = newFile("b");
    CommitFootprint footprint =
        footprint(
            formatVersion,
            BY_DATA,
            t -> {
              t.newFastAppend().appendFile(a1).appendFile(a2).appendFile(b1).commit();
              t.newRewrite()
                  .validateFromSnapshot(t.currentSnapshot().snapshotId())
                  .deleteFile(a1)
                  .deleteFile(a2)
                  .deleteFile(b1)
                  .addFile(newFile("a"))
                  .addFile(newFile("b"))
                  .commit();
            });
    assertThat(footprint.checks()).hasSize(1);
    CommitFootprint.Check check = footprint.checks().get(0);
    assertThat(check.kind()).isEqualTo(CommitFootprint.Check.Kind.NO_DELETES_ADDED);
    assertThat(check.scope().partitions())
        .extracting(partition -> partition.second().get(0, String.class))
        .containsExactly("a", "b");
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void aDynamicOverwriteNamesEachPartitionOnce(int formatVersion) {
    CommitFootprint footprint =
        footprint(
            formatVersion,
            BY_DATA,
            t ->
                t.newReplacePartitions()
                    .addFile(newFile("a"))
                    .addFile(newFile("a"))
                    .addFile(newFile("b"))
                    .commit());
    assertThat(footprint.checks()).isNotEmpty();
    assertThat(footprint.checks())
        .allSatisfy(
            check ->
                assertThat(check.scope().partitions())
                    .extracting(partition -> partition.second().get(0, String.class))
                    .containsExactly("a", "b"));
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void aRowDeltaThatValidatesNothingChecksNothing(int formatVersion) {
    assertThat(footprint(formatVersion, t -> t.newRowDelta().addRows(newFile()).commit()))
        .isEqualTo(CommitFootprint.validated(java.util.List.of()));
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void aProducerThatValidatesItsAncestryIsOpaque(int formatVersion) {
    SnapshotAncestryValidator validator =
        new SnapshotAncestryValidator() {
          @Override
          public boolean validate(Iterable<Snapshot> ancestors) {
            return true;
          }

          @Override
          public String errorMessage() {
            return "never";
          }
        };
    assertThat(
            footprint(
                formatVersion,
                t -> t.newRowDelta().addRows(newFile()).validateWith(validator).commit()))
        .isEqualTo(CommitFootprint.OPAQUE);
  }
}
