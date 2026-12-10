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
import static org.assertj.core.api.Assertions.within;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/**
 * A build from a base checks and indexes only the snapshots and snapshot log entries it appended to
 * the base's ({@link AppendedList}): it must end as a build that checks and indexes them all does.
 */
public class TestTableMetadataBuildFromBase {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), required(2, "data", Types.StringType.get()));
  private static final String LOCATION = "s3://bucket/warehouse/db/table";
  private static final long MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final DynFields.UnboundField<List<Snapshot>> SNAPSHOTS =
      DynFields.builder().hiddenImpl(TableMetadata.class, "snapshots").build();

  @Test
  public void aChainOfCommitsSharesTheBasesSnapshotsAndLog() {
    TableMetadata base = reload(withHistory(2, 3), 1);
    TableMetadata first = commit(base, snapshot(4, 4L, 3L, base));
    TableMetadata second = commit(first, snapshot(5, 5L, 4L, first));

    assertThat(snapshotsOf(second)).isInstanceOf(AppendedList.class);
    AppendedList<Snapshot> snapshots = (AppendedList<Snapshot>) snapshotsOf(second);
    assertThat(snapshots.extendsList(snapshotsOf(first))).isTrue();
    assertThat(snapshots.extendsList(snapshotsOf(base))).isTrue();
    AppendedList<HistoryEntry> log = (AppendedList<HistoryEntry>) second.snapshotLog();
    assertThat(log.extendsList(first.snapshotLog())).isTrue();
    assertThat(log.extendsList(base.snapshotLog())).isTrue();

    assertThat(second.snapshots())
        .extracting(Snapshot::snapshotId)
        .containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(second.snapshotLog())
        .extracting(HistoryEntry::snapshotId)
        .containsExactly(1L, 2L, 3L, 4L, 5L);
    for (long id = 1; id <= 5; id += 1) {
      assertThat(second.snapshot(id).snapshotId()).isEqualTo(id);
    }

    assertThat(first.snapshot(5L)).isNull();
    assertThat(first.snapshots()).hasSize(4);
    assertThat(first.snapshotLog()).hasSize(4);
  }

  @Test
  public void aSnapshotThatMovesTheLastSequenceNumberBackFailsAsBefore() {
    TableMetadata base = reload(withHistory(2, 3), 1);
    Snapshot replace =
        new BaseSnapshot(
            1,
            9,
            null,
            base.lastUpdatedMillis() + 1,
            DataOperations.OVERWRITE,
            ImmutableMap.of(),
            SCHEMA.schemaId(),
            LOCATION + "/metadata/snap-9.avro",
            null,
            null,
            null);

    for (boolean checkAll : new boolean[] {false, true}) {
      TableMetadata.Builder builder =
          TableMetadata.buildFrom(base).setBranchSnapshot(replace, "main");
      assertThatThrownBy(checkAll ? builder::buildCheckingAllSnapshots : builder::build)
          .isInstanceOf(ValidationException.class)
          .hasMessage(
              "Invalid snapshot with sequence number 2 greater than last sequence number 1");
    }
  }

  @Test
  public void aSnapshotLogEntryOutOfOrderFailsAsBefore() {
    TableMetadata base = reload(withHistory(2, 3), 1);
    long lastLogged = base.snapshotLog().get(2).timestampMillis();
    Snapshot late =
        new BaseSnapshot(
            4,
            4,
            3L,
            lastLogged - 2 * MINUTE,
            DataOperations.APPEND,
            ImmutableMap.of(),
            SCHEMA.schemaId(),
            LOCATION + "/metadata/snap-4.avro",
            null,
            null,
            null);

    for (boolean checkAll : new boolean[] {false, true}) {
      TableMetadata.Builder builder = TableMetadata.buildFrom(base).setBranchSnapshot(late, "main");
      assertThatThrownBy(checkAll ? builder::buildCheckingAllSnapshots : builder::build)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("[BUG] Expected sorted snapshot log entries.");
    }
  }

  @Test
  public void aBuildFromABaseEndsAsABuildCheckingEverySnapshotDoes() {
    Stats stats = new Stats();
    for (int seed = 0; seed < 400; seed += 1) {
      new Run(seed, stats).run(40);
    }

    // the property reached the paths it is about
    assertThat(stats.committed).isGreaterThan(5000);
    assertThat(stats.carriedSnapshots).isGreaterThan(stats.committed / 4);
    assertThat(stats.carriedLog).isGreaterThan(stats.committed / 4);
    assertThat(stats.forks).isGreaterThan(500);
    assertThat(stats.lazy).isGreaterThan(500);
    assertThat(stats.failures)
        .containsKeys(
            "Invalid snapshot with sequence number",
            "[BUG] Expected sorted snapshot log entries.",
            "Invalid update timestamp",
            "Snapshot already exists for id",
            "Cannot set main to unknown snapshot");
  }

  private static class Stats {
    private int committed = 0;
    private int carriedSnapshots = 0;
    private int carriedLog = 0;
    private int forks = 0;
    private int lazy = 0;
    private final Map<String, Integer> failures = Maps.newHashMap();
  }

  /** One random history of a table, each commit built twice: from its base, and checking all. */
  private static class Run {
    private final int seed;
    private final Stats stats;
    private final Random random;
    private final int formatVersion;
    private final List<TableMetadata> versions = Lists.newArrayList();
    private final List<Long> ids = Lists.newArrayList();
    private TableMetadata current;
    private boolean currentIsLazy = false;
    private long nextId = 1;
    private long clock = System.currentTimeMillis();
    private int metadataFiles = 0;
    // every snapshot a version of the table held, which a lazy table's supplier gives, as a
    // catalog gives the snapshots of the table it holds
    private final Map<Long, Snapshot> committed = Maps.newLinkedHashMap();

    private Run(int seed, Stats stats) {
      this.seed = seed;
      this.stats = stats;
      this.random = new Random(seed);
      this.formatVersion = 1 + random.nextInt(3);
      this.current =
          TableMetadata.newTableMetadata(
              SCHEMA,
              PartitionSpec.unpartitioned(),
              SortOrder.unsorted(),
              LOCATION,
              ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)));
    }

    private void run(int steps) {
      for (int step = 0; step < steps; step += 1) {
        String context = String.format("seed %s (v%s), step %s", seed, formatVersion, step);
        int action = random.nextInt(12);
        if (action == 0) {
          this.current = reload(current, ++metadataFiles);
          this.currentIsLazy = false;
        } else if (action == 1) {
          this.current = reloadLazily(current, ++metadataFiles, committed);
          this.currentIsLazy = true;
        } else {
          commit(context);
        }
      }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private void commit(String context) {
      TableMetadata base = current;
      boolean fork = !versions.isEmpty() && random.nextInt(6) == 0;
      if (fork) {
        base = versions.get(random.nextInt(versions.size()));
      }

      Draft draft = new Draft(base);
      List<Consumer<TableMetadata.Builder>> ops = Lists.newArrayList();
      int count = 1 + random.nextInt(3);
      for (int op = 0; op < count; op += 1) {
        ops.add(draft.next());
      }

      TableMetadata built = buildBothWays(base, ops, context);
      if (built == null) {
        return;
      }

      stats.committed += 1;
      stats.forks += fork ? 1 : 0;
      stats.lazy += currentIsLazy && !fork ? 1 : 0;
      List<Snapshot> snapshots = snapshotsOf(built);
      if (snapshots instanceof AppendedList
          && ((AppendedList<Snapshot>) snapshots).extendsList(snapshotsOf(base))) {
        stats.carriedSnapshots += 1;
      }

      if (built.snapshotLog() instanceof AppendedList
          && ((AppendedList<HistoryEntry>) built.snapshotLog()).extendsList(base.snapshotLog())) {
        stats.carriedLog += 1;
      }

      versions.add(built);
      for (MetadataUpdate change : built.changes()) {
        if (change instanceof MetadataUpdate.AddSnapshot) {
          Snapshot added = ((MetadataUpdate.AddSnapshot) change).snapshot();
          committed.put(added.snapshotId(), added);
        }
      }

      this.clock = Math.max(clock, draft.clock);
      this.current = built;
      if (fork) {
        this.currentIsLazy = false;
      }

      if (random.nextBoolean()) {
        // the table as a catalog holds it once committed, with its metadata file's location
        String location = metadataFile(++metadataFiles);
        TableMetadata held =
            buildBothWays(
                built,
                ImmutableList.of(
                    builder -> builder.withMetadataLocation(location).discardChanges()),
                context + " (held)");
        if (held != null) {
          versions.add(held);
          this.current = held;
        }
      }
    }

    /** Builds the commit from base, both ways, in either order, and checks they end alike. */
    private TableMetadata buildBothWays(
        TableMetadata base, List<Consumer<TableMetadata.Builder>> ops, String context) {
      Outcome fromBase;
      Outcome checkingAll;
      if (random.nextBoolean()) {
        fromBase = new Outcome(base, ops, false);
        checkingAll = new Outcome(base, ops, true);
      } else {
        checkingAll = new Outcome(base, ops, true);
        fromBase = new Outcome(base, ops, false);
      }

      if (fromBase.failure != null || checkingAll.failure != null) {
        assertThat(fromBase.failure)
            .as("%s: a build from the base failed only checking all", context)
            .isNotNull();
        assertThat(checkingAll.failure)
            .as(
                "%s: a build from the base failed only from the base: %s",
                context, fromBase.failure)
            .isNotNull();
        assertThat(fromBase.failure).as(context).hasSameClassAs(checkingAll.failure);
        assertThat(withoutTimes(fromBase.failure.getMessage()))
            .as(context)
            .isEqualTo(withoutTimes(checkingAll.failure.getMessage()));
        stats.failures.merge(kind(fromBase.failure.getMessage()), 1, Integer::sum);
        return null;
      }

      assertSameMetadata(fromBase.metadata, checkingAll.metadata, context);
      return fromBase.metadata;
    }

    private void assertSameMetadata(TableMetadata actual, TableMetadata expected, String context) {
      assertThat(actual.formatVersion()).as(context).isEqualTo(expected.formatVersion());
      assertThat(actual.metadataFileLocation())
          .as(context)
          .isEqualTo(expected.metadataFileLocation());
      assertThat(actual.lastSequenceNumber()).as(context).isEqualTo(expected.lastSequenceNumber());
      assertThat(actual.nextRowId()).as(context).isEqualTo(expected.nextRowId());
      assertThat(actual.refs()).as(context).isEqualTo(expected.refs());
      assertThat(actual.currentSnapshot()).as(context).isEqualTo(expected.currentSnapshot());
      assertThat(actual.previousFiles()).as(context).isEqualTo(expected.previousFiles());
      assertThat(actual.changes())
          .as(context)
          .extracting(Object::getClass)
          .isEqualTo(Lists.transform(expected.changes(), Object::getClass));

      // what each holds before it loads any snapshot, and each lookup of an id ever drawn
      assertThat(snapshotsOf(actual)).as(context).isEqualTo(snapshotsOf(expected));
      for (long id : ids) {
        assertThat(actual.snapshotIfKnown(id)).as(context).isEqualTo(expected.snapshotIfKnown(id));
      }

      assertThat(actual.snapshotIfKnown(nextId)).as(context).isNull();
      assertThat(actual.snapshotLog())
          .as(context)
          .extracting(HistoryEntry::snapshotId)
          .isEqualTo(Lists.transform(expected.snapshotLog(), HistoryEntry::snapshotId));
      for (int pos = 0; pos < actual.snapshotLog().size(); pos += 1) {
        // a rollback logs the time each build ran
        assertThat(actual.snapshotLog().get(pos).timestampMillis())
            .as(context)
            .isCloseTo(expected.snapshotLog().get(pos).timestampMillis(), within(10_000L));
      }

      if (random.nextInt(5) == 0) {
        // loading the rest of a lazy table's snapshots may fail: the supplier gives the
        // snapshots of every version of the table, and of a reused id the last
        RuntimeException actualFailure = loadFailure(actual);
        RuntimeException expectedFailure = loadFailure(expected);
        if (actualFailure != null || expectedFailure != null) {
          assertThat(actualFailure).as(context).isNotNull().hasSameClassAs(expectedFailure);
          assertThat(actualFailure.getMessage())
              .as(context)
              .isEqualTo(expectedFailure.getMessage());
          return;
        }

        assertThat(actual.snapshots()).as(context).isEqualTo(expected.snapshots());
        for (long id : ids) {
          assertThat(actual.snapshot(id)).as(context).isEqualTo(expected.snapshot(id));
        }
      }
    }

    /** What a commit does, drawn from what its base holds as each step changes it. */
    private class Draft {
      private long sequenceNumber;
      private long rowId;
      private long clock;
      private final Map<String, Long> refs;

      private Draft(TableMetadata base) {
        this.sequenceNumber = base.lastSequenceNumber();
        this.rowId = base.nextRowId();
        this.clock = Run.this.clock;
        this.refs = Maps.newHashMap(Maps.transformValues(base.refs(), SnapshotRef::snapshotId));
      }

      @SuppressWarnings("checkstyle:CyclomaticComplexity")
      private Consumer<TableMetadata.Builder> next() {
        int kind = random.nextInt(100);
        if (kind < 30) {
          Snapshot snapshot = snapshot(refs.get(SnapshotRef.MAIN_BRANCH));
          refs.put(SnapshotRef.MAIN_BRANCH, snapshot.snapshotId());
          return builder -> builder.setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH);
        } else if (kind < 40) {
          String branch = "branch" + random.nextInt(2);
          Long parent = refs.getOrDefault(branch, refs.get(SnapshotRef.MAIN_BRANCH));
          Snapshot snapshot = snapshot(parent);
          refs.put(branch, snapshot.snapshotId());
          return builder -> builder.setBranchSnapshot(snapshot, branch);
        } else if (kind < 45) {
          Snapshot snapshot = snapshot(refs.get(SnapshotRef.MAIN_BRANCH));
          return builder -> builder.addSnapshot(snapshot);
        } else if (kind < 52 && !ids.isEmpty()) {
          String tag = "tag" + random.nextInt(3);
          long id = anyId();
          return builder -> builder.setRef(tag, SnapshotRef.tagBuilder(id).build());
        } else if (kind < 60 && !ids.isEmpty()) {
          long id = anyId();
          refs.put(SnapshotRef.MAIN_BRANCH, id);
          return builder -> builder.setBranchSnapshot(id, SnapshotRef.MAIN_BRANCH);
        } else if (kind < 65 && !refs.isEmpty()) {
          String ref = Lists.newArrayList(refs.keySet()).get(random.nextInt(refs.size()));
          refs.remove(ref);
          return builder -> builder.removeRef(ref);
        } else if (kind < 72 && !ids.isEmpty()) {
          Set<Long> expired = Sets.newHashSet();
          for (int count = 1 + random.nextInt(3); count > 0; count -= 1) {
            expired.add(anyId());
          }

          return builder -> builder.removeSnapshots(expired);
        } else if (kind < 77) {
          Map<String, String> properties = ImmutableMap.of("p" + random.nextInt(4), "v" + kind);
          return builder -> builder.setProperties(properties);
        } else if (kind < 81 && !ids.isEmpty()) {
          // an id drawn before, which the table may or may not hold
          Snapshot snapshot = snapshot(refs.get(SnapshotRef.MAIN_BRANCH), anyId());
          return builder -> builder.addSnapshot(snapshot);
        } else if (kind < 86 && formatVersion > 1) {
          // a replace's snapshot, which may reuse a sequence number, moving the last one back
          long reused = Math.max(0, sequenceNumber - random.nextInt(3));
          Snapshot snapshot =
              snapshot(null, nextId++, reused, Math.max(clock, System.currentTimeMillis()) + 1);
          this.sequenceNumber = reused;
          refs.put(SnapshotRef.MAIN_BRANCH, snapshot.snapshotId());
          return builder -> builder.setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH);
        } else if (kind < 90) {
          // logged two minutes before the last entry
          Snapshot snapshot =
              snapshot(
                  refs.get(SnapshotRef.MAIN_BRANCH),
                  nextId++,
                  nextSequenceNumber(),
                  clock - 2 * MINUTE);
          return builder -> builder.setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH);
        } else if (kind < 94) {
          // logged five minutes after the build
          Snapshot snapshot =
              snapshot(
                  refs.get(SnapshotRef.MAIN_BRANCH),
                  nextId++,
                  nextSequenceNumber(),
                  System.currentTimeMillis() + 5 * MINUTE);
          return builder -> builder.setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH);
        } else {
          Snapshot snapshot = snapshot(refs.get(SnapshotRef.MAIN_BRANCH));
          refs.put(SnapshotRef.MAIN_BRANCH, snapshot.snapshotId());
          return builder -> builder.setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH);
        }
      }

      private long anyId() {
        return ids.get(random.nextInt(ids.size()));
      }

      private long nextSequenceNumber() {
        if (formatVersion == 1) {
          return 0;
        }

        this.sequenceNumber += 1;
        return sequenceNumber;
      }

      private Snapshot snapshot(Long parent) {
        return snapshot(parent, nextId++);
      }

      private Snapshot snapshot(Long parent, long id) {
        this.clock = Math.max(clock, System.currentTimeMillis()) + 1 + random.nextInt(3);
        return snapshot(parent, id, nextSequenceNumber(), clock);
      }

      private Snapshot snapshot(Long parent, long id, long seq, long timestampMillis) {
        if (!ids.contains(id)) {
          ids.add(id);
        }

        Long firstRowId = null;
        Long addedRows = null;
        if (formatVersion >= 3) {
          firstRowId = rowId;
          addedRows = (long) random.nextInt(5);
          this.rowId += addedRows;
        }

        return new BaseSnapshot(
            seq,
            id,
            parent,
            timestampMillis,
            DataOperations.APPEND,
            ImmutableMap.of(),
            SCHEMA.schemaId(),
            LOCATION + "/metadata/snap-" + id + ".avro",
            firstRowId,
            addedRows,
            null);
      }
    }
  }

  /** A build's metadata, or why it failed. */
  private static class Outcome {
    private TableMetadata metadata = null;
    private RuntimeException failure = null;

    private Outcome(
        TableMetadata base, List<Consumer<TableMetadata.Builder>> ops, boolean checkAll) {
      try {
        TableMetadata.Builder builder = TableMetadata.buildFrom(base);
        ops.forEach(op -> op.accept(builder));
        this.metadata = checkAll ? builder.buildCheckingAllSnapshots() : builder.build();
      } catch (RuntimeException e) {
        this.failure = e;
      }
    }
  }

  private static RuntimeException loadFailure(TableMetadata metadata) {
    try {
      metadata.snapshots();
      return null;
    } catch (RuntimeException e) {
      return e;
    }
  }

  /** A failure's message with its times (13 or more digits) left out: each build ran at its own. */
  private static String withoutTimes(String message) {
    return message == null ? null : message.replaceAll("\\d{13,}", "<time>");
  }

  /** A failure's message up to its first value, the kind of failure it is. */
  private static String kind(String message) {
    String kind = message.split("[:%0-9]")[0].trim();
    return kind.endsWith(" with sequence number") ? "Invalid snapshot with sequence number" : kind;
  }

  private static List<Snapshot> snapshotsOf(TableMetadata metadata) {
    return SNAPSHOTS.get(metadata);
  }

  private static String metadataFile(int version) {
    return LOCATION + "/metadata/v" + version + ".metadata.json";
  }

  /** The table as a catalog loads it from a metadata file: everything indexed and checked. */
  private static TableMetadata reload(TableMetadata metadata, int version) {
    return TableMetadataParser.fromJson(
        metadataFile(version), TableMetadataParser.toJson(metadata));
  }

  /**
   * The table as a REST catalog's refs mode loads it: refs' snapshots, the rest on demand from the
   * catalog, which gives those in {@code committed}, and first all those {@code metadata} holds.
   */
  private static TableMetadata reloadLazily(
      TableMetadata metadata, int version, Map<Long, Snapshot> committed) {
    TableMetadata loaded = reload(metadata, version);
    loaded.snapshots().forEach(snapshot -> committed.put(snapshot.snapshotId(), snapshot));
    TableMetadata refsOnly =
        TableMetadata.buildFrom(loaded)
            .withMetadataLocation(loaded.metadataFileLocation())
            .suppressHistoricalSnapshots()
            .build();
    return TableMetadata.buildFrom(reload(refsOnly, version))
        .withMetadataLocation(loaded.metadataFileLocation())
        .setPreviousFileLocation(null)
        .setSnapshotsSupplier(() -> ImmutableList.copyOf(committed.values()))
        .discardChanges()
        .build();
  }

  /** A table of {@code count} snapshots, each current in turn. */
  private static TableMetadata withHistory(int formatVersion, int count) {
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            LOCATION,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)));
    for (long id = 1; id <= count; id += 1) {
      metadata = commit(metadata, snapshot(id, id, id > 1 ? id - 1 : null, metadata));
    }

    return metadata;
  }

  private static Snapshot snapshot(long seq, long id, Long parent, TableMetadata base) {
    return new BaseSnapshot(
        seq,
        id,
        parent,
        base.lastUpdatedMillis() + 1,
        DataOperations.APPEND,
        ImmutableMap.of(),
        SCHEMA.schemaId(),
        LOCATION + "/metadata/snap-" + id + ".avro",
        null,
        null,
        null);
  }

  /** The table after a commit of {@code snapshot} to main, as a catalog holds it. */
  private static TableMetadata commit(TableMetadata base, Snapshot snapshot) {
    TableMetadata committed =
        TableMetadata.buildFrom(base).setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH).build();
    return TableMetadata.buildFrom(committed)
        .withMetadataLocation(metadataFile((int) snapshot.snapshotId() + 100))
        .discardChanges()
        .build();
  }
}
