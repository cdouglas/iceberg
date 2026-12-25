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

import static org.apache.iceberg.TableProperties.COMMIT_MAX_RETRY_WAIT_MS;
import static org.apache.iceberg.TableProperties.COMMIT_MAX_RETRY_WAIT_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS;
import static org.apache.iceberg.TableProperties.COMMIT_MIN_RETRY_WAIT_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES;
import static org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES_DEFAULT;
import static org.apache.iceberg.TableProperties.COMMIT_TOTAL_RETRY_TIME_MS;
import static org.apache.iceberg.TableProperties.COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.GC_ENABLED_DEFAULT;
import static org.apache.iceberg.TableProperties.MAX_REF_AGE_MS;
import static org.apache.iceberg.TableProperties.MAX_REF_AGE_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS;
import static org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS_DEFAULT;
import static org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP;
import static org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP_DEFAULT;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("UnnecessaryAnonymousClass")
class RemoveSnapshots implements ExpireSnapshots {
  private static final Logger LOG = LoggerFactory.getLogger(RemoveSnapshots.class);

  // Creates an executor service that runs each task in the thread that invokes execute/submit.
  private static final ExecutorService DEFAULT_DELETE_EXECUTOR_SERVICE =
      MoreExecutors.newDirectExecutorService();

  private final TableOperations ops;
  // the snapshots the caller expires by id
  private final Set<Long> idsToRemove = Sets.newHashSet();
  private final long now;
  // what the caller sets, else the table's retention: see internalApply
  private Long expireOlderThan = null;
  private Integer minNumSnapshots = null;
  private TableMetadata base;
  private long defaultMaxRefAgeMs;
  private long defaultExpireOlderThan;
  private int defaultMinNumSnapshots;
  private Consumer<String> deleteFunc = null;
  private ExecutorService deleteExecutorService = DEFAULT_DELETE_EXECUTOR_SERVICE;
  private ExecutorService planExecutorService;
  private Boolean incrementalCleanup;
  private boolean specifiedSnapshotId = false;
  // the snapshots the attempt that committed removed: those of its base its metadata lacks
  private Set<Long> removedSnapshotIds = Sets.newHashSet();
  private boolean cleanExpiredMetadata = false;
  private boolean cleanExpiredFiles = true;
  private CleanupLevel cleanupLevel = CleanupLevel.ALL;
  // set in a transaction, which cleans up once it has committed: see cleanUpAfterTransaction
  private boolean cleanUpAfterTransaction = false;

  RemoveSnapshots(TableOperations ops) {
    this.ops = ops;
    this.base = ops.current();
    checkGcEnabled(base);
    this.now = System.currentTimeMillis();
  }

  private static void checkGcEnabled(TableMetadata metadata) {
    ValidationException.check(
        PropertyUtil.propertyAsBoolean(metadata.properties(), GC_ENABLED, GC_ENABLED_DEFAULT),
        "Cannot expire snapshots: GC is disabled (deleting files may corrupt other tables)");
  }

  @Override
  public ExpireSnapshots cleanExpiredFiles(boolean clean) {
    Preconditions.checkArgument(
        cleanupLevel == CleanupLevel.ALL,
        "Cannot set cleanExpiredFiles when cleanupLevel has already been set to: %s",
        cleanupLevel);
    this.cleanExpiredFiles = clean;
    this.cleanupLevel = clean ? CleanupLevel.ALL : CleanupLevel.NONE;
    return this;
  }

  @Override
  public ExpireSnapshots expireSnapshotId(long expireSnapshotId) {
    LOG.info("Expiring snapshot with id: {}", expireSnapshotId);
    idsToRemove.add(expireSnapshotId);
    specifiedSnapshotId = true;
    return this;
  }

  @Override
  public ExpireSnapshots expireOlderThan(long timestampMillis) {
    LOG.info(
        "Expiring snapshots older than: {} ({})",
        DateTimeUtil.formatTimestampMillis(timestampMillis),
        timestampMillis);
    this.expireOlderThan = timestampMillis;
    return this;
  }

  @Override
  public ExpireSnapshots retainLast(int numSnapshots) {
    Preconditions.checkArgument(
        1 <= numSnapshots,
        "Number of snapshots to retain must be at least 1, cannot be: %s",
        numSnapshots);
    this.minNumSnapshots = numSnapshots;
    return this;
  }

  @Override
  public ExpireSnapshots deleteWith(Consumer<String> newDeleteFunc) {
    this.deleteFunc = newDeleteFunc;
    return this;
  }

  @Override
  public ExpireSnapshots executeDeleteWith(ExecutorService executorService) {
    this.deleteExecutorService = executorService;
    return this;
  }

  @Override
  public ExpireSnapshots planWith(ExecutorService executorService) {
    this.planExecutorService = executorService;
    return this;
  }

  protected ExecutorService planExecutorService() {
    if (planExecutorService == null) {
      this.planExecutorService = ThreadPools.getWorkerPool();
    }

    return planExecutorService;
  }

  @Override
  public ExpireSnapshots cleanExpiredMetadata(boolean clean) {
    this.cleanExpiredMetadata = clean;
    return this;
  }

  @Override
  public ExpireSnapshots cleanupLevel(CleanupLevel level) {
    Preconditions.checkArgument(null != level, "Invalid cleanup level: null");
    Preconditions.checkArgument(
        cleanExpiredFiles || level == CleanupLevel.NONE,
        "Cannot set cleanupLevel to %s when cleanExpiredFiles was explicitly set to false",
        level);
    this.cleanupLevel = level;
    return this;
  }

  @Override
  public List<Snapshot> apply() {
    TableMetadata updated = internalApply();
    List<Snapshot> removed = Lists.newArrayList(base.snapshots());
    removed.removeAll(updated.snapshots());

    return removed;
  }

  private TableMetadata internalApply() {
    this.base = ops.refresh();
    // the table's GC and retention settings, from the metadata this attempt commits on: another
    // writer may have changed them since this expiry was created
    checkGcEnabled(base);
    this.defaultExpireOlderThan =
        expireOlderThan != null
            ? expireOlderThan
            : now
                - PropertyUtil.propertyAsLong(
                    base.properties(), MAX_SNAPSHOT_AGE_MS, MAX_SNAPSHOT_AGE_MS_DEFAULT);
    this.defaultMinNumSnapshots =
        minNumSnapshots != null
            ? minNumSnapshots
            : PropertyUtil.propertyAsInt(
                base.properties(), MIN_SNAPSHOTS_TO_KEEP, MIN_SNAPSHOTS_TO_KEEP_DEFAULT);
    this.defaultMaxRefAgeMs =
        PropertyUtil.propertyAsLong(base.properties(), MAX_REF_AGE_MS, MAX_REF_AGE_MS_DEFAULT);
    // attempt to clean expired metadata even if there are no snapshots to expire
    // table metadata builder takes care of the case when this should actually be a no-op
    if (base.snapshots().isEmpty() && !cleanExpiredMetadata) {
      return base;
    }

    Set<Long> idsToRetain = Sets.newHashSet();
    // Identify refs that should be removed
    Map<String, SnapshotRef> retainedRefs = computeRetainedRefs(base.refs());
    Map<Long, List<String>> retainedIdToRefs = Maps.newHashMap();
    for (Map.Entry<String, SnapshotRef> retainedRefEntry : retainedRefs.entrySet()) {
      long snapshotId = retainedRefEntry.getValue().snapshotId();
      retainedIdToRefs.putIfAbsent(snapshotId, Lists.newArrayList());
      retainedIdToRefs.get(snapshotId).add(retainedRefEntry.getKey());
      idsToRetain.add(snapshotId);
    }

    for (long idToRemove : idsToRemove) {
      List<String> refsForId = retainedIdToRefs.get(idToRemove);
      Preconditions.checkArgument(
          refsForId == null,
          "Cannot expire %s. Still referenced by refs: %s",
          idToRemove,
          refsForId);
    }

    idsToRetain.addAll(computeAllBranchSnapshotsToRetain(retainedRefs.values()));
    idsToRetain.addAll(unreferencedSnapshotsToRetain(retainedRefs.values()));

    TableMetadata.Builder updatedMetaBuilder = TableMetadata.buildFrom(base);

    base.refs().keySet().stream()
        .filter(ref -> !retainedRefs.containsKey(ref))
        .forEach(updatedMetaBuilder::removeRef);

    // computed on each attempt's metadata: a retry after a conflict must not remove a snapshot
    // that an earlier attempt's metadata did not retain but this one does, nor one that is gone
    Set<Long> snapshotsToRemove =
        base.snapshots().stream()
            .map(Snapshot::snapshotId)
            .filter(snapshot -> idsToRemove.contains(snapshot) || !idsToRetain.contains(snapshot))
            .collect(Collectors.toSet());
    updatedMetaBuilder.removeSnapshots(snapshotsToRemove);

    if (cleanExpiredMetadata) {
      Set<Integer> reachableSpecs = Sets.newConcurrentHashSet();
      reachableSpecs.add(base.defaultSpecId());
      Set<Integer> reachableSchemas = Sets.newConcurrentHashSet();
      reachableSchemas.add(base.currentSchemaId());

      boolean mayHaveExpiredSpecs = base.specs().size() > 1;

      Tasks.foreach(idsToRetain)
          .executeWith(planExecutorService())
          .run(
              snapshotId -> {
                Snapshot snapshot = base.snapshot(snapshotId);
                if (mayHaveExpiredSpecs && reachableSpecs.size() < base.specs().size()) {
                  snapshot.allManifests(ops.io()).stream()
                      .map(ManifestFile::partitionSpecId)
                      .forEach(reachableSpecs::add);
                }
                reachableSchemas.add(snapshot.schemaId());
              });

      Set<Integer> specsToRemove =
          base.specs().stream()
              .map(PartitionSpec::specId)
              .filter(specId -> !reachableSpecs.contains(specId))
              .collect(Collectors.toSet());
      updatedMetaBuilder.removeSpecs(specsToRemove);

      Set<Integer> schemasToRemove =
          base.schemas().stream()
              .map(Schema::schemaId)
              .filter(schemaId -> !reachableSchemas.contains(schemaId))
              .collect(Collectors.toSet());
      updatedMetaBuilder.removeSchemas(schemasToRemove);
    }

    return updatedMetaBuilder.build();
  }

  private Map<String, SnapshotRef> computeRetainedRefs(Map<String, SnapshotRef> refs) {
    Map<String, SnapshotRef> retainedRefs = Maps.newHashMap();
    for (Map.Entry<String, SnapshotRef> refEntry : refs.entrySet()) {
      String name = refEntry.getKey();
      SnapshotRef ref = refEntry.getValue();
      if (name.equals(SnapshotRef.MAIN_BRANCH)) {
        retainedRefs.put(name, ref);
        continue;
      }

      Snapshot snapshot = base.snapshot(ref.snapshotId());
      long maxRefAgeMs = ref.maxRefAgeMs() != null ? ref.maxRefAgeMs() : defaultMaxRefAgeMs;
      if (snapshot != null) {
        long refAgeMs = now - snapshot.timestampMillis();
        if (refAgeMs <= maxRefAgeMs) {
          retainedRefs.put(name, ref);
        }
      } else {
        LOG.warn("Removing invalid ref {}: snapshot {} does not exist", name, ref.snapshotId());
      }
    }

    return retainedRefs;
  }

  private Set<Long> computeAllBranchSnapshotsToRetain(Collection<SnapshotRef> refs) {
    Set<Long> branchSnapshotsToRetain = Sets.newHashSet();
    for (SnapshotRef ref : refs) {
      if (ref.isBranch()) {
        long expireSnapshotsOlderThan =
            ref.maxSnapshotAgeMs() != null ? now - ref.maxSnapshotAgeMs() : defaultExpireOlderThan;
        int minSnapshotsToKeep =
            ref.minSnapshotsToKeep() != null ? ref.minSnapshotsToKeep() : defaultMinNumSnapshots;
        branchSnapshotsToRetain.addAll(
            computeBranchSnapshotsToRetain(
                ref.snapshotId(), expireSnapshotsOlderThan, minSnapshotsToKeep));
      }
    }

    return branchSnapshotsToRetain;
  }

  private Set<Long> computeBranchSnapshotsToRetain(
      long snapshot, long expireSnapshotsOlderThan, int minSnapshotsToKeep) {
    Set<Long> idsToRetain = Sets.newHashSet();
    for (Snapshot ancestor : SnapshotUtil.ancestorsOf(snapshot, base::snapshot)) {
      if (idsToRetain.size() < minSnapshotsToKeep
          || ancestor.timestampMillis() >= expireSnapshotsOlderThan) {
        idsToRetain.add(ancestor.snapshotId());
      } else {
        return idsToRetain;
      }
    }

    return idsToRetain;
  }

  private Set<Long> unreferencedSnapshotsToRetain(Collection<SnapshotRef> refs) {
    Set<Long> referencedSnapshots = Sets.newHashSet();
    for (SnapshotRef ref : refs) {
      if (ref.isBranch()) {
        for (Snapshot snapshot : SnapshotUtil.ancestorsOf(ref.snapshotId(), base::snapshot)) {
          referencedSnapshots.add(snapshot.snapshotId());
        }
      } else {
        referencedSnapshots.add(ref.snapshotId());
      }
    }

    Set<Long> snapshotsToRetain = Sets.newHashSet();
    for (Snapshot snapshot : base.snapshots()) {
      if (!referencedSnapshots.contains(snapshot.snapshotId())
          && // unreferenced
          snapshot.timestampMillis() >= defaultExpireOlderThan) { // not old enough to expire
        snapshotsToRetain.add(snapshot.snapshotId());
      }
    }

    return snapshotsToRetain;
  }

  @Override
  public void commit() {
    Tasks.foreach(ops)
        .retry(base.propertyAsInt(COMMIT_NUM_RETRIES, COMMIT_NUM_RETRIES_DEFAULT))
        .exponentialBackoff(
            base.propertyAsInt(COMMIT_MIN_RETRY_WAIT_MS, COMMIT_MIN_RETRY_WAIT_MS_DEFAULT),
            base.propertyAsInt(COMMIT_MAX_RETRY_WAIT_MS, COMMIT_MAX_RETRY_WAIT_MS_DEFAULT),
            base.propertyAsInt(COMMIT_TOTAL_RETRY_TIME_MS, COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT),
            2.0 /* exponential */)
        .onlyRetryOn(CommitFailedException.class)
        .run(
            item -> {
              TableMetadata updated = internalApply();
              ops.commit(base, updated);
              this.removedSnapshotIds = removedIds(base, updated);
            });
    LOG.info(
        "Committed snapshot changes and prepare to clean up files at level={}",
        cleanupLevel.name());

    if (CleanupLevel.NONE != cleanupLevel && !base.snapshots().isEmpty()) {
      if (!cleanUpAfterTransaction) {
        cleanExpiredSnapshots(ops::refresh);
      } else if (Boolean.TRUE.equals(incrementalCleanup)) {
        // fail now, as an expiry outside a transaction does, rather than once it has committed
        validateCleanupCanBeIncremental(ops.current());
      }
    }
  }

  /**
   * Defers the cleanup of expired files to {@link #cleanUpAfterTransaction(Supplier)}. A
   * transaction commits its expiry when the transaction commits, which may fail, and a retry may
   * remove other snapshots: until then, the files of the snapshots this expiry removes are still
   * committed.
   */
  RemoveSnapshots cleanUpOnceTransactionCommits() {
    this.cleanUpAfterTransaction = true;
    return this;
  }

  /**
   * Cleans up the files of the snapshots this expiry removed, once the transaction it is part of
   * has committed, against the table as {@code committed} reads it back. That is the table's, not
   * the transaction's metadata ({@code ops}): a catalog may commit the transaction onto a newer
   * version of the table than the one it staged on (a REST server applies its updates to the table
   * as it is then), whose snapshots since may reach the files of a snapshot this expiry removed, as
   * another writer's cherry-pick of it or commit to a branch from it does.
   */
  void cleanUpAfterTransaction(Supplier<TableMetadata> committed) {
    if (cleanUpAfterTransaction
        && CleanupLevel.NONE != cleanupLevel
        && !base.snapshots().isEmpty()) {
      cleanExpiredSnapshots(committed);
    }
  }

  ExpireSnapshots withIncrementalCleanup(boolean useIncrementalCleanup) {
    this.incrementalCleanup = useIncrementalCleanup;
    return this;
  }

  // readBack reads the table as it is now that the expiry has committed
  private void cleanExpiredSnapshots(Supplier<TableMetadata> readBack) {
    // The expiry has committed: a cleanup that cannot run leaves files behind, and the expiry
    // stands
    TableMetadata current;
    try {
      current = readBack.get();
      // A table read back lazily (a REST catalog's refs mode) reads the snapshots its refs do not
      // name when asked: read them here, where a failure skips the cleanup as a failed refresh does
      current.snapshots();
    } catch (RuntimeException e) {
      LOG.warn("Failed to read the table back after expiring snapshots, skipping file cleanup", e);
      return;
    }

    // A snapshot the base has, the table lacks now, and this expiry did not remove, another writer
    // removed: before this expiry landed, where the catalog applied it to newer metadata (as a REST
    // server applies a commit's updates to the table as it is), or since. Its files are that
    // writer's to clean up, which may have kept them; Iceberg's retry on a fresh read would not
    // have seen it. The cleanup runs on the base without them.
    Set<Long> removedByOthers = Sets.newHashSet();
    for (Snapshot snapshot : base.snapshots()) {
      long snapshotId = snapshot.snapshotId();
      if (current.snapshot(snapshotId) == null && !removedSnapshotIds.contains(snapshotId)) {
        removedByOthers.add(snapshotId);
      }
    }

    TableMetadata beforeExpiration =
        removedByOthers.isEmpty()
            ? base
            : TableMetadata.buildFrom(base).removeSnapshots(removedByOthers).build();

    boolean incremental;
    if (!removedByOthers.isEmpty()) {
      // Incremental cleanup reads main's history from the base: after another writer rolled main
      // back and removed the snapshot it left, the files that snapshot deleted are live again
      LOG.info(
          "Snapshots {} were removed by another commit: cleaning up by reachability",
          removedByOthers);
      incremental = false;
    } else if (Boolean.TRUE.equals(incrementalCleanup)) {
      validateCleanupCanBeIncremental(current);
      incremental = true;
    } else if (incrementalCleanup == null) {
      incremental =
          !specifiedSnapshotId
              && !hasRemovedNonMainAncestors(beforeExpiration, current)
              && !hasNonMainSnapshots(current);
    } else {
      incremental = false;
    }

    LOG.info("Cleaning up expired files (local, {})", incremental ? "incremental" : "reachable");

    FileCleanupStrategy cleanupStrategy =
        incremental
            ? new IncrementalFileCleanup(
                ops.io(), deleteExecutorService, planExecutorService(), deleteFunc)
            : new ReachableFileCleanup(
                ops.io(), deleteExecutorService, planExecutorService(), deleteFunc);

    try {
      cleanupStrategy.cleanFiles(beforeExpiration, current, cleanupLevel);
    } catch (RuntimeException e) {
      LOG.warn("Failed to clean up the files of expired snapshots", e);
    }
  }

  private void validateCleanupCanBeIncremental(TableMetadata current) {
    if (specifiedSnapshotId) {
      throw new UnsupportedOperationException(
          "Cannot clean files incrementally when snapshot IDs are specified");
    }

    if (hasRemovedNonMainAncestors(base, current)) {
      throw new UnsupportedOperationException(
          "Cannot incrementally clean files when snapshots outside of main ancestry were removed");
    }

    if (hasNonMainSnapshots(current)) {
      throw new UnsupportedOperationException(
          "Cannot incrementally clean files when there are snapshots outside of main");
    }
  }

  /** The ids of the snapshots {@code before} has and {@code after} lacks. */
  private static Set<Long> removedIds(TableMetadata before, TableMetadata after) {
    Set<Long> removed = Sets.newHashSet();
    for (Snapshot snapshot : before.snapshots()) {
      if (after.snapshot(snapshot.snapshotId()) == null) {
        removed.add(snapshot.snapshotId());
      }
    }

    return removed;
  }

  private boolean hasRemovedNonMainAncestors(
      TableMetadata beforeExpiration, TableMetadata afterExpiration) {
    Set<Long> mainAncestors = mainAncestors(beforeExpiration);
    for (Snapshot snapshotBeforeExpiration : beforeExpiration.snapshots()) {
      boolean removedSnapshot =
          afterExpiration.snapshot(snapshotBeforeExpiration.snapshotId()) == null;
      boolean snapshotInMainAncestry =
          mainAncestors.contains(snapshotBeforeExpiration.snapshotId());
      if (removedSnapshot && !snapshotInMainAncestry) {
        return true;
      }
    }

    return false;
  }

  private boolean hasNonMainSnapshots(TableMetadata metadata) {
    if (metadata.currentSnapshot() == null) {
      return !metadata.snapshots().isEmpty();
    }

    Set<Long> mainAncestors = mainAncestors(metadata);

    for (Snapshot snapshot : metadata.snapshots()) {
      if (!mainAncestors.contains(snapshot.snapshotId())) {
        return true;
      }
    }

    return false;
  }

  private Set<Long> mainAncestors(TableMetadata metadata) {
    Set<Long> ancestors = Sets.newHashSet();
    if (metadata.currentSnapshot() == null) {
      return ancestors;
    }

    for (Snapshot ancestor :
        SnapshotUtil.ancestorsOf(metadata.currentSnapshot().snapshotId(), metadata::snapshot)) {
      ancestors.add(ancestor.snapshotId());
    }

    return ancestors;
  }
}
