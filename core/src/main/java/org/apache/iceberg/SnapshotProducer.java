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
import static org.apache.iceberg.TableProperties.MANIFEST_TARGET_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT;
import static org.apache.iceberg.TableProperties.SNAPSHOT_ID_INHERITANCE_ENABLED;
import static org.apache.iceberg.TableProperties.SNAPSHOT_ID_INHERITANCE_ENABLED_DEFAULT;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.encryption.StandardEncryptionManager.FileEncryptionKeys;
import org.apache.iceberg.events.CreateSnapshotEvent;
import org.apache.iceberg.events.Listeners;
import org.apache.iceberg.exceptions.CleanableFailure;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.metrics.CommitMetrics;
import org.apache.iceberg.metrics.CommitMetricsResult;
import org.apache.iceberg.metrics.DefaultMetricsContext;
import org.apache.iceberg.metrics.ImmutableCommitReport;
import org.apache.iceberg.metrics.LoggingMetricsReporter;
import org.apache.iceberg.metrics.MetricsReporter;
import org.apache.iceberg.metrics.Timer.Timed;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.math.IntMath;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.Exceptions;
import org.apache.iceberg.util.ManifestFileUtil;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps common functionality to create a new snapshot.
 *
 * <p>The number of attempted commits is controlled by {@link TableProperties#COMMIT_NUM_RETRIES}
 * and {@link TableProperties#COMMIT_NUM_RETRIES_DEFAULT} properties. A commit's first attempt
 * applies its changes to the table as its operations hold it where they allow it ({@link
 * TableOperations#canStageOnCurrent}), and again on a refresh if that fails; each retry to the
 * table as a refresh finds it.
 */
@SuppressWarnings("UnnecessaryAnonymousClass")
abstract class SnapshotProducer<ThisT> implements SnapshotUpdate<ThisT> {
  private static final Logger LOG = LoggerFactory.getLogger(SnapshotProducer.class);
  static final int MIN_FILE_GROUP_SIZE = 10_000;
  static final Set<ManifestFile> EMPTY_SET = Sets.newHashSet();

  /** Default callback used to delete files. */
  private final Consumer<String> defaultDelete =
      new Consumer<String>() {
        @Override
        public void accept(String file) {
          ops.io().deleteFile(file);
        }
      };

  /** Cache used to enrich ManifestFile instances that are written to a ManifestListWriter. */
  private final LoadingCache<ManifestFile, ManifestFile> manifestsWithMetadata;

  private final TableOperations ops;
  private final boolean strictCleanup;
  private final boolean canInheritSnapshotId;
  private final String commitUUID = UUID.randomUUID().toString();
  private final AtomicInteger manifestCount = new AtomicInteger(0);
  private final AtomicInteger attempt = new AtomicInteger(0);
  private final List<String> manifestLists = Lists.newArrayList();
  private final long targetManifestSizeBytes;
  private final FileFormat manifestFormat;
  private final Map<String, String> manifestWriterProps;
  private MetricsReporter reporter = LoggingMetricsReporter.instance();
  private volatile Long snapshotId = null;
  private TableMetadata base;
  // Encryption keys required by the manifest list written in the current commit attempt.
  private FileEncryptionKeys manifestListEncryptionKeys;
  private boolean stageOnly = false;
  // whether the attempt applying now is the first of a commit, which may stage on the table as its
  // operations hold it (TableOperations#canStageOnCurrent); a retry, or an apply() outside a
  // commit, refreshes. And whether the attempt applying now staged on it
  private boolean firstAttempt = false;
  private boolean stagedOnCurrent = false;
  private Consumer<String> deleteFunc = defaultDelete;
  private SnapshotAncestryValidator snapshotAncestryValidator =
      SnapshotAncestryValidator.NON_VALIDATING;

  private ExecutorService workerPool;
  private ExecutorService writePool;
  private int writePoolParallelism = ThreadPools.WORKER_THREAD_POOL_SIZE;
  private String targetBranch = SnapshotRef.MAIN_BRANCH;
  private CommitMetrics commitMetrics;

  protected SnapshotProducer(TableOperations ops) {
    this.ops = ops;
    this.strictCleanup = ops.requireStrictCleanup();
    this.base = ops.current();
    this.manifestsWithMetadata = Caffeine.newBuilder().build(file -> addMetadata(ops, file));
    this.targetManifestSizeBytes =
        ops.current()
            .propertyAsLong(MANIFEST_TARGET_SIZE_BYTES, MANIFEST_TARGET_SIZE_BYTES_DEFAULT);
    this.manifestFormat =
        ops.current().formatVersion() >= TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS
            ? FileFormat.PARQUET
            : FileFormat.AVRO;
    this.manifestWriterProps = manifestWriterProperties(ops.current());
    boolean snapshotIdInheritanceEnabled =
        ops.current()
            .propertyAsBoolean(
                SNAPSHOT_ID_INHERITANCE_ENABLED, SNAPSHOT_ID_INHERITANCE_ENABLED_DEFAULT);
    this.canInheritSnapshotId = ops.current().formatVersion() > 1 || snapshotIdInheritanceEnabled;
  }

  protected abstract ThisT self();

  @Override
  public ThisT stageOnly() {
    this.stageOnly = true;
    return self();
  }

  @Override
  public ThisT scanManifestsWith(ExecutorService executorService) {
    this.workerPool = executorService;
    return self();
  }

  @Override
  public ThisT writeManifestsWith(ExecutorService executorService, int parallelism) {
    Preconditions.checkArgument(executorService != null, "Executor service cannot be null");
    Preconditions.checkArgument(
        parallelism > 0, "Parallelism must be greater than 0, but was: %s", parallelism);
    this.writePool = executorService;
    this.writePoolParallelism = parallelism;
    return self();
  }

  /**
   * Set a validator to check snapshot ancestry before committing changes.
   *
   * <p>If there is no parent snapshot, an empty iterable will be supplied to the validator.
   *
   * @param validator a validator to check snapshot ancestry validity
   * @return this for method chaining
   */
  @Override
  public ThisT validateWith(SnapshotAncestryValidator validator) {
    this.snapshotAncestryValidator = validator;
    return self();
  }

  protected TableOperations ops() {
    return ops;
  }

  protected CommitMetrics commitMetrics() {
    if (commitMetrics == null) {
      this.commitMetrics = CommitMetrics.of(new DefaultMetricsContext());
    }

    return commitMetrics;
  }

  protected ThisT reportWith(MetricsReporter newReporter) {
    this.reporter = newReporter;
    return self();
  }

  /**
   * A setter for the target branch on which snapshot producer operation should be performed
   *
   * @param branch to set as target branch
   */
  protected void targetBranch(String branch) {
    Preconditions.checkArgument(branch != null, "Invalid branch name: null");
    boolean refExists = base.ref(branch) != null;
    Preconditions.checkArgument(
        !refExists || base.ref(branch).isBranch(),
        "%s is a tag, not a branch. Tags cannot be targets for producing snapshots",
        branch);
    this.targetBranch = branch;
  }

  protected String targetBranch() {
    return targetBranch;
  }

  protected ExecutorService workerPool() {
    if (workerPool == null) {
      this.workerPool = ThreadPools.getWorkerPool();
    }

    return workerPool;
  }

  protected ExecutorService writePool() {
    if (writePool == null) {
      this.writePool = ThreadPools.getWorkerPool();
    }

    return writePool;
  }

  @Override
  public ThisT deleteWith(Consumer<String> deleteCallback) {
    Preconditions.checkArgument(
        this.deleteFunc == defaultDelete, "Cannot set delete callback more than once");
    this.deleteFunc = deleteCallback;
    return self();
  }

  /**
   * Clean up any uncommitted manifests that were created.
   *
   * <p>Manifests may not be committed if apply is called more because a commit conflict has
   * occurred. Implementations may keep around manifests because the same changes will be made by
   * both apply calls. This method instructs the implementation to clean up those manifests and
   * passes the paths of the manifests that were actually committed.
   *
   * @param committed a set of manifest paths that were actually committed
   */
  protected abstract void cleanUncommitted(Set<ManifestFile> committed);

  /**
   * A string that describes the action that produced the new snapshot.
   *
   * @return a string operation
   */
  protected abstract String operation();

  /**
   * Validate the current metadata.
   *
   * <p>Child operations can override this to add custom validation.
   *
   * @param currentMetadata current table metadata to validate
   * @param snapshot ending snapshot on the lineage which is being validated
   */
  protected void validate(TableMetadata currentMetadata, Snapshot snapshot) {}

  /**
   * Validates that no data file in {@code added} has a live DV in {@code parent}. A DV names its
   * data file by path, so one left in the table after its file was removed, or committed for a file
   * not in the table, would name the file again once a commit added it at that path, with a data
   * sequence number older than the file's: a DV that deletes nothing in it. Reads only the parent's
   * delete manifests that can hold an added file's partition.
   */
  protected void validateNoDVsForAddedDataFiles(
      TableMetadata currentMetadata, Snapshot parent, Iterable<DataFile> added) {
    if (parent == null || currentMetadata.formatVersion() < 3) {
      return;
    }

    Map<String, DataFile> addedByPath = Maps.newHashMap();
    List<Pair<Integer, StructLike>> partitions = Lists.newArrayList();
    for (DataFile file : added) {
      addedByPath.put(file.location(), file);
      partitions.add(Pair.of(file.specId(), file.partition()));
    }

    if (addedByPath.isEmpty()) {
      return;
    }

    for (ManifestFile manifest : parent.deleteManifests(ops.io())) {
      if ((manifest.hasAddedFiles() || manifest.hasExistingFiles())
          && ManifestFileUtil.canContainAny(manifest, partitions, currentMetadata.specsById())) {
        validateNoDVsFor(addedByPath, manifest, currentMetadata);
      }
    }
  }

  private void validateNoDVsFor(
      Map<String, DataFile> addedByPath, ManifestFile manifest, TableMetadata currentMetadata) {
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, ops.io(), currentMetadata.specsById())
            .select(
                ImmutableList.of(
                    DataFile.CONTENT.name(),
                    DataFile.FILE_PATH.name(),
                    DataFile.FILE_FORMAT.name(),
                    DataFile.REFERENCED_DATA_FILE.name()))) {
      for (DeleteFile file : reader) {
        if (ContentFileUtil.isDV(file) && addedByPath.containsKey(file.referencedDataFile())) {
          throw new ValidationException(
              "Cannot add data file %s: DV %s for a data file at that path is in the table",
              file.referencedDataFile(), file.location());
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to validate the DVs of added data files", e);
    }
  }

  /**
   * Apply the update's changes to the given metadata and snapshot. Return the new manifest list.
   *
   * @param metadataToUpdate the base table metadata to apply changes to
   * @param snapshot snapshot to apply the changes to
   * @return a manifest list for the new snapshot.
   */
  protected abstract List<ManifestFile> apply(TableMetadata metadataToUpdate, Snapshot snapshot);

  @Override
  public Snapshot apply() {
    refresh();
    Snapshot parentSnapshot = SnapshotUtil.latestSnapshot(base, targetBranch);

    long sequenceNumber = base.nextSequenceNumber();
    Long parentSnapshotId = parentSnapshot == null ? null : parentSnapshot.snapshotId();

    runValidations(parentSnapshot);

    List<ManifestFile> manifests = apply(base, parentSnapshot);

    // a manifest written by an earlier attempt, or appended, may be of a spec removed since
    for (ManifestFile manifest : manifests) {
      ValidationException.check(
          base.spec(manifest.partitionSpecId()) != null,
          "Cannot commit manifest %s: its partition spec %s was removed concurrently",
          manifest.path(),
          manifest.partitionSpecId());
    }

    // Enrich with per-manifest metadata (counts, partition summaries) in parallel.
    // This is independent of the output path (Avro file vs inline sink).
    ManifestFile[] enriched = new ManifestFile[manifests.size()];
    Tasks.range(enriched.length)
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPool())
        .run(index -> enriched[index] = withMetadata(manifests.get(index)));
    List<ManifestFile> enrichedManifests = Arrays.asList(enriched);

    // Choose output path: if ops is a ManifestListSink, stage the manifest list
    // inline (no file write). Otherwise, write the Avro manifest list file. A table that encrypts
    // its manifest lists keeps them in files, as an inline list would be stored unencrypted.
    ManifestListResult result;
    if (ops instanceof ManifestListSink
        && !(ops.encryption() instanceof StandardEncryptionManager)) {
      result =
          stageManifestList(
              (ManifestListSink) ops, enrichedManifests, sequenceNumber, parentSnapshotId);
    } else {
      result = writeManifestList(enrichedManifests, sequenceNumber, parentSnapshotId);
    }

    Long nextRowId = null;
    Long assignedRows = null;
    if (base.formatVersion() >= 3) {
      nextRowId = base.nextRowId();
      assignedRows = result.nextRowIdAfter - base.nextRowId();
    }

    Map<String, String> summary = summary();
    String operation = operation();

    if (summary != null && DataOperations.REPLACE.equals(operation)) {
      long addedRecords =
          PropertyUtil.propertyAsLong(summary, SnapshotSummary.ADDED_RECORDS_PROP, 0L);
      long replacedRecords =
          PropertyUtil.propertyAsLong(summary, SnapshotSummary.DELETED_RECORDS_PROP, 0L);

      // added may be less than replaced when records are already deleted by delete files
      Preconditions.checkArgument(
          addedRecords <= replacedRecords,
          "Invalid REPLACE operation: %s added records > %s replaced records",
          addedRecords,
          replacedRecords);
    }

    this.manifestListEncryptionKeys = result.encryptionKeys;

    // Sink path: return an InlineSnapshot that carries the manifest list in-memory,
    // so subsequent commits (which read parentSnapshot.allManifests) don't attempt
    // a FileIO read of a nonexistent manifest list file. It carries the commit's footprint, which
    // the catalog writes with it.
    if (result.inlineManifests != null) {
      return new InlineSnapshot(
          sequenceNumber,
          snapshotId(),
          parentSnapshotId,
          System.currentTimeMillis(),
          operation(),
          summary(base),
          base.currentSchemaId(),
          nextRowId,
          assignedRows,
          null,
          result.inlineManifests,
          footprint(base, parentSnapshot));
    }

    return new BaseSnapshot(
        sequenceNumber,
        snapshotId(),
        parentSnapshotId,
        System.currentTimeMillis(),
        operation(),
        summary(base),
        base.currentSchemaId(),
        result.manifestListLocation,
        nextRowId,
        assignedRows,
        manifestListEncryptionKeys != null ? manifestListEncryptionKeys.fileKey().keyId() : null);
  }

  private void runValidations(Snapshot parentSnapshot) {
    beforeValidation();
    validate(base, parentSnapshot);

    // Validate snapshot ancestry
    Iterable<Snapshot> snapshotAncestry =
        parentSnapshot != null
            ? SnapshotUtil.ancestorsOf(parentSnapshot.snapshotId(), base::snapshot)
            : List.of();

    boolean valid = snapshotAncestryValidator.validate(snapshotAncestry);
    ValidationException.check(
        valid, "Snapshot ancestry validation failed: %s", snapshotAncestryValidator.errorMessage());
  }

  /**
   * Result of producing a manifest list for a snapshot. Exactly one of {@link
   * #manifestListLocation} or {@link #inlineManifests} is non-null: the former for the Avro file
   * path, the latter for the inline sink path.
   */
  private static final class ManifestListResult {
    final String manifestListLocation;
    final List<ManifestFile> inlineManifests;
    final long nextRowIdAfter;
    final FileEncryptionKeys encryptionKeys;

    static ManifestListResult written(
        String location, long nextRowIdAfter, FileEncryptionKeys encryptionKeys) {
      return new ManifestListResult(location, null, nextRowIdAfter, encryptionKeys);
    }

    static ManifestListResult staged(List<ManifestFile> manifests, long nextRowIdAfter) {
      return new ManifestListResult(null, manifests, nextRowIdAfter, null);
    }

    private ManifestListResult(
        String manifestListLocation,
        List<ManifestFile> inlineManifests,
        long nextRowIdAfter,
        FileEncryptionKeys encryptionKeys) {
      this.manifestListLocation = manifestListLocation;
      this.inlineManifests = inlineManifests;
      this.nextRowIdAfter = nextRowIdAfter;
      this.encryptionKeys = encryptionKeys;
    }
  }

  /** Default path: write the manifest list to an external Avro file. */
  private ManifestListResult writeManifestList(
      List<ManifestFile> enrichedManifests, long sequenceNumber, Long parentSnapshotId) {
    OutputFile manifestList = manifestListPath();
    ManifestListWriter writer =
        ManifestLists.write(
            ops.current().formatVersion(),
            manifestList,
            ops.encryption(),
            snapshotId(),
            parentSnapshotId,
            sequenceNumber,
            base.nextRowId());

    try (writer) {
      // keep track of the manifest lists created
      manifestLists.add(manifestList.location());
      writer.addAll(enrichedManifests);
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to write manifest list file");
    }

    long nextRowIdAfter = base.formatVersion() >= 3 ? writer.nextRowId() : 0L;
    return ManifestListResult.written(
        manifestList.location(), nextRowIdAfter, writer.encryptionKeys());
  }

  /**
   * Inline path: finalize manifests in-memory, compute the add/remove delta vs parent, and hand the
   * delta to the sink. The returned {@link InlineSnapshot} still carries the full finalized list so
   * that subsequent commits in the same session can read parent manifests without reconstructing
   * from the sink.
   */
  private ManifestListResult stageManifestList(
      ManifestListSink sink,
      List<ManifestFile> enrichedManifests,
      long sequenceNumber,
      Long parentSnapshotId) {
    int formatVersion = ops.current().formatVersion();
    long baseNextRowId = base.nextRowId();

    // Apply the same field transformations that ManifestListWriter does: assign
    // sequence numbers for manifests from this commit (UNASSIGNED_SEQ -> commit seq)
    // and assign first-row-id for v3+ data manifests that don't already have one.
    List<ManifestFile> finalized = Lists.newArrayListWithExpectedSize(enrichedManifests.size());
    long nextRowId = baseNextRowId;
    for (ManifestFile mf : enrichedManifests) {
      if (formatVersion < 2) {
        finalized.add(mf);
        continue;
      }

      long seq = mf.sequenceNumber();
      long minSeq = mf.minSequenceNumber();
      if (seq == ManifestWriter.UNASSIGNED_SEQ) {
        Preconditions.checkState(
            snapshotId() == mf.snapshotId(),
            "Found unassigned sequence number for a manifest from snapshot: %s",
            mf.snapshotId());
        seq = sequenceNumber;
      }
      if (minSeq == ManifestWriter.UNASSIGNED_SEQ) {
        Preconditions.checkState(
            snapshotId() == mf.snapshotId(),
            "Found unassigned sequence number for a manifest from snapshot: %s",
            mf.snapshotId());
        minSeq = sequenceNumber;
      }

      Long firstRowId = mf.firstRowId();
      if (formatVersion >= 3 && mf.content() == ManifestContent.DATA && firstRowId == null) {
        firstRowId = nextRowId;
        nextRowId += mf.existingRowsCount() + mf.addedRowsCount();
      }

      finalized.add(
          new GenericManifestFile(
              mf.path(),
              mf.length(),
              mf.partitionSpecId(),
              mf.content(),
              seq,
              minSeq,
              mf.snapshotId(),
              mf.partitions(),
              mf.keyMetadata(),
              mf.addedFilesCount(),
              mf.addedRowsCount(),
              mf.existingFilesCount(),
              mf.existingRowsCount(),
              mf.deletedFilesCount(),
              mf.deletedRowsCount(),
              firstRowId));
    }

    // Compute the delta relative to the parent snapshot's manifest list.
    // Carried-forward manifests (same path in both) are implicit — zero bytes
    // in the intention record; the catalog already has them from prior state.
    Snapshot parentSnapshot = SnapshotUtil.latestSnapshot(base, targetBranch);
    List<ManifestFile> parentManifests =
        parentSnapshot == null ? ImmutableList.of() : parentSnapshot.allManifests(ops.io());
    ManifestListSink.ManifestListDelta delta = computeManifestListDelta(parentManifests, finalized);

    Long rowIdForSink = formatVersion >= 3 ? baseNextRowId : null;
    Long rowIdAfter = formatVersion >= 3 ? nextRowId : null;
    sink.stageManifestListDelta(
        sequenceNumber, snapshotId(), parentSnapshotId, rowIdForSink, delta, rowIdAfter);

    return ManifestListResult.staged(finalized, formatVersion >= 3 ? nextRowId : 0L);
  }

  /** Computes the add/remove delta between two manifest lists, identified by path. */
  private static ManifestListSink.ManifestListDelta computeManifestListDelta(
      List<ManifestFile> parent, List<ManifestFile> current) {
    Set<String> parentPaths = Sets.newHashSetWithExpectedSize(parent.size());
    for (ManifestFile mf : parent) {
      parentPaths.add(mf.path());
    }

    Set<String> currentPaths = Sets.newHashSetWithExpectedSize(current.size());
    List<ManifestFile> added = Lists.newArrayList();
    for (ManifestFile mf : current) {
      currentPaths.add(mf.path());
      if (!parentPaths.contains(mf.path())) {
        added.add(mf);
      }
    }

    List<String> removedPaths = Lists.newArrayList();
    for (ManifestFile mf : parent) {
      if (!currentPaths.contains(mf.path())) {
        removedPaths.add(mf.path());
      }
    }

    return new ManifestListSink.ManifestListDelta(added, removedPaths);
  }

  protected abstract Map<String, String> summary();

  /**
   * What this commit, applied to {@code base} on {@code parent}, depends on beyond what it writes:
   * what its retry on a table that changed since would check again ({@link CommitFootprint}). A
   * producer that cannot say is {@link CommitFootprint#OPAQUE}, the default.
   *
   * @param base the metadata the commit applies to
   * @param parent the snapshot the commit's snapshot follows, or null
   * @return the commit's footprint
   */
  protected CommitFootprint footprint(TableMetadata base, Snapshot parent) {
    return CommitFootprint.OPAQUE;
  }

  /** Called before each attempt's {@code validate}. */
  protected void beforeValidation() {}

  /** Whether the commit validates its snapshot's ancestry with a validator of its caller's. */
  protected boolean validatesAncestry() {
    return snapshotAncestryValidator != SnapshotAncestryValidator.NON_VALIDATING;
  }

  /** Returns the snapshot summary from the implementation and updates totals. */
  private Map<String, String> summary(TableMetadata previous) {
    Map<String, String> summary = summary();

    if (summary == null) {
      return ImmutableMap.of();
    }

    Map<String, String> previousSummary;
    SnapshotRef previousBranchHead = previous.ref(targetBranch);
    if (previousBranchHead != null) {
      if (previous.snapshot(previousBranchHead.snapshotId()).summary() != null) {
        previousSummary = previous.snapshot(previousBranchHead.snapshotId()).summary();
      } else {
        // previous snapshot had no summary, use an empty summary
        previousSummary = ImmutableMap.of();
      }
    } else {
      // if there was no previous snapshot, default the summary to start totals at 0
      ImmutableMap.Builder<String, String> summaryBuilder = ImmutableMap.builder();
      summaryBuilder
          .put(SnapshotSummary.TOTAL_RECORDS_PROP, "0")
          .put(SnapshotSummary.TOTAL_FILE_SIZE_PROP, "0")
          .put(SnapshotSummary.TOTAL_DATA_FILES_PROP, "0")
          .put(SnapshotSummary.TOTAL_DELETE_FILES_PROP, "0")
          .put(SnapshotSummary.TOTAL_POS_DELETES_PROP, "0")
          .put(SnapshotSummary.TOTAL_EQ_DELETES_PROP, "0");
      previousSummary = summaryBuilder.build();
    }

    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();

    // copy all summary properties from the implementation
    builder.putAll(summary);

    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_RECORDS_PROP,
        summary,
        SnapshotSummary.ADDED_RECORDS_PROP,
        SnapshotSummary.DELETED_RECORDS_PROP);
    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_FILE_SIZE_PROP,
        summary,
        SnapshotSummary.ADDED_FILE_SIZE_PROP,
        SnapshotSummary.REMOVED_FILE_SIZE_PROP);
    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_DATA_FILES_PROP,
        summary,
        SnapshotSummary.ADDED_FILES_PROP,
        SnapshotSummary.DELETED_FILES_PROP);
    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_DELETE_FILES_PROP,
        summary,
        SnapshotSummary.ADDED_DELETE_FILES_PROP,
        SnapshotSummary.REMOVED_DELETE_FILES_PROP);
    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_POS_DELETES_PROP,
        summary,
        SnapshotSummary.ADDED_POS_DELETES_PROP,
        SnapshotSummary.REMOVED_POS_DELETES_PROP);
    updateTotal(
        builder,
        previousSummary,
        SnapshotSummary.TOTAL_EQ_DELETES_PROP,
        summary,
        SnapshotSummary.ADDED_EQ_DELETES_PROP,
        SnapshotSummary.REMOVED_EQ_DELETES_PROP);

    builder.putAll(EnvironmentContext.get());
    return builder.build();
  }

  protected TableMetadata current() {
    return base;
  }

  protected TableMetadata refresh() {
    this.stagedOnCurrent = firstAttempt && ops.canStageOnCurrent();
    this.base = stagedOnCurrent ? ops.current() : ops.refresh();
    return base;
  }

  /**
   * Returns the partition spec of files this commit adds, from the metadata it applies to.
   *
   * <p>Another writer may have removed the spec since the files were added: an expiry that cleans
   * expired metadata removes the specs no remaining snapshot uses. The files cannot be read without
   * their spec, so the commit fails.
   *
   * @param specId the spec id of the files
   * @return the partition spec with that id
   * @throws ValidationException if the metadata this commit applies to has no spec with that id
   */
  protected PartitionSpec specForNewFiles(int specId) {
    PartitionSpec spec = base.spec(specId);
    ValidationException.check(
        spec != null,
        "Cannot commit files of partition spec %s: the spec was removed concurrently",
        specId);
    return spec;
  }

  @Override
  @SuppressWarnings("checkstyle:CyclomaticComplexity")
  public void commit() {
    // this is always set to the latest commit attempt's snapshot id.
    AtomicLong newSnapshotId = new AtomicLong(-1L);
    AtomicInteger attempts = new AtomicInteger(0);
    try (Timed ignore = commitMetrics().totalDuration().start()) {
      try {
        Tasks.foreach(ops)
            .retry(base.propertyAsInt(COMMIT_NUM_RETRIES, COMMIT_NUM_RETRIES_DEFAULT))
            .exponentialBackoff(
                base.propertyAsInt(COMMIT_MIN_RETRY_WAIT_MS, COMMIT_MIN_RETRY_WAIT_MS_DEFAULT),
                base.propertyAsInt(COMMIT_MAX_RETRY_WAIT_MS, COMMIT_MAX_RETRY_WAIT_MS_DEFAULT),
                base.propertyAsInt(COMMIT_TOTAL_RETRY_TIME_MS, COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT),
                2.0 /* exponential */)
            .onlyRetryOn(CommitFailedException.class)
            .countAttempts(commitMetrics().attempts())
            .run(
                taskOps -> {
                  Snapshot newSnapshot;
                  this.firstAttempt = attempts.getAndIncrement() == 0;
                  try {
                    newSnapshot = apply();
                  } catch (RuntimeException e) {
                    if (!stagedOnCurrent && !(e instanceof NotFoundException)) {
                      throw e;
                    }

                    // staged on the table as its operations held it, which another writer may have
                    // changed since (a file it reads removed, a snapshot its checks need added):
                    // applied again on a refresh, as without staging on it. Or a file of the table
                    // as this attempt read it is gone: another writer's drop with purge, or its
                    // expiry's cleanup, may have deleted it since the refresh. Applied again on
                    // another refresh, which finds the table dropped or moved on; a file the table
                    // still names is missing, and its NotFoundException stands
                    if (stagedOnCurrent) {
                      LOG.debug("Applying again on a refreshed table", e);
                    } else {
                      LOG.info("Applying again on a refreshed table: a file it read is gone", e);
                    }

                    this.firstAttempt = false;
                    newSnapshot = apply();
                  } finally {
                    this.firstAttempt = false;
                    this.stagedOnCurrent = false;
                  }
                  newSnapshotId.set(newSnapshot.snapshotId());
                  TableMetadata.Builder update = TableMetadata.buildFrom(base);
                  // a snapshot with the id this producer generated is new unless this producer
                  // committed it already (commit() called again): then it is among the loaded
                  // snapshots when it is a ref's head, or when the table was loaded with all its
                  // snapshots since, and an unloaded one is left to the catalog's commit, as a
                  // collision is. A snapshot apply() returned with another id is looked up wherever
                  // it is, which may load all snapshots when they are loaded lazily
                  Long producedSnapshotId = snapshotId;
                  boolean isProducedSnapshot =
                      producedSnapshotId != null && producedSnapshotId == newSnapshot.snapshotId();
                  Snapshot existing =
                      isProducedSnapshot
                          ? base.snapshotIfKnown(newSnapshot.snapshotId())
                          : base.snapshot(newSnapshot.snapshotId());
                  if (existing != null) {
                    // this is a rollback operation
                    update.setBranchSnapshot(newSnapshot.snapshotId(), targetBranch);
                  } else {
                    if (manifestListEncryptionKeys != null) {
                      update.addEncryptionKey(manifestListEncryptionKeys.keyEncryptionKey());
                      update.addEncryptionKey(manifestListEncryptionKeys.fileKey());
                    }

                    if (stageOnly) {
                      update.addSnapshot(newSnapshot);
                    } else {
                      update.setBranchSnapshot(newSnapshot, targetBranch);
                    }
                  }

                  TableMetadata updated = update.build();
                  if (updated.changes().isEmpty()) {
                    // do not commit if the metadata has not changed. for example, this may happen
                    // when setting the current
                    // snapshot to an ID that is already current. note that this check uses
                    // identity.
                    return;
                  }

                  // if the table UUID is missing, add it here. the UUID will be re-created each
                  // time
                  // this operation retries
                  // to ensure that if a concurrent operation assigns the UUID, this operation will
                  // not fail.
                  taskOps.commit(base, updated.withUUID());
                });

      } catch (CommitStateUnknownException commitStateUnknownException) {
        throw commitStateUnknownException;
      } catch (RuntimeException e) {
        if (!strictCleanup || e instanceof CleanableFailure) {
          Exceptions.suppressAndThrow(e, this::cleanAll);
        }

        throw e;
      }

      try {
        LOG.info("Committed snapshot {} ({})", newSnapshotId.get(), getClass().getSimpleName());

        // at this point, the commit must have succeeded. the snapshot is loaded by id from the
        // table as the catalog committed it, in case another commit was added since.
        // it might not be known which commit attempt succeeded in some cases, so this only cleans
        // up the one that actually did succeed. operations whose commit returns the table as
        // committed (REST's) hold it as current, and others refresh on current() after a commit,
        // so the table is refreshed only if the current one lacks the snapshot
        Snapshot saved = ops.current().snapshot(newSnapshotId.get());
        if (saved == null) {
          saved = ops.refresh().snapshot(newSnapshotId.get());
        }
        if (saved != null) {
          if (cleanupAfterCommit()) {
            cleanUncommitted(Sets.newHashSet(saved.allManifests(ops.io())));
          }

          // also clean up unused manifest lists created by multiple attempts
          for (String manifestList : manifestLists) {
            if (!manifestList.equals(saved.manifestListLocation())) {
              deleteFile(manifestList);
            }
          }
        } else {
          // saved may not be present if the latest metadata couldn't be loaded due to eventual
          // consistency problems in refresh. in that case, don't clean up.
          LOG.warn("Failed to load committed snapshot, skipping manifest clean-up");
        }
      } catch (Throwable e) {
        LOG.warn(
            "Failed to load committed table metadata or during cleanup, skipping further cleanup",
            e);
      }
    }

    try {
      notifyListeners();
    } catch (Throwable e) {
      LOG.warn("Failed to notify event listeners", e);
    }
  }

  private void notifyListeners() {
    try {
      Object event = updateEvent();
      if (event != null) {
        Listeners.notifyAll(event);

        if (event instanceof CreateSnapshotEvent) {
          CreateSnapshotEvent createSnapshotEvent = (CreateSnapshotEvent) event;

          reporter.report(
              ImmutableCommitReport.builder()
                  .tableName(createSnapshotEvent.tableName())
                  .snapshotId(createSnapshotEvent.snapshotId())
                  .operation(createSnapshotEvent.operation())
                  .sequenceNumber(createSnapshotEvent.sequenceNumber())
                  .metadata(EnvironmentContext.get())
                  .commitMetrics(
                      CommitMetricsResult.from(commitMetrics(), createSnapshotEvent.summary()))
                  .build());
        }
      }
    } catch (RuntimeException e) {
      LOG.warn("Failed to notify listeners", e);
    }
  }

  protected void cleanAll() {
    for (String manifestList : manifestLists) {
      deleteFile(manifestList);
    }
    manifestLists.clear();
    cleanUncommitted(EMPTY_SET);
  }

  protected void deleteFile(String path) {
    deleteFunc.accept(path);
  }

  protected OutputFile manifestListPath() {
    return ops.io()
        .newOutputFile(
            ops.metadataFileLocation(
                FileFormat.AVRO.addExtension(
                    String.format(
                        Locale.ROOT,
                        "snap-%d-%d-%s",
                        snapshotId(),
                        attempt.incrementAndGet(),
                        commitUUID))));
  }

  protected EncryptedOutputFile newManifestOutputFile() {
    String manifestFileLocation =
        ops.metadataFileLocation(
            manifestFormat.addExtension(commitUUID + "-m" + manifestCount.getAndIncrement()));
    OutputFile rawOutputFile = ops.io().newOutputFile(manifestFileLocation);
    return ops.encryption().encrypt(rawOutputFile);
  }

  protected ManifestWriter<DataFile> newManifestWriter(PartitionSpec spec) {
    return ManifestFiles.write(
        ops.current().formatVersion(),
        spec,
        newManifestOutputFile(),
        snapshotId(),
        manifestWriterProps);
  }

  protected ManifestWriter<DeleteFile> newDeleteManifestWriter(PartitionSpec spec) {
    return ManifestFiles.writeDeleteManifest(
        ops.current().formatVersion(),
        spec,
        newManifestOutputFile(),
        snapshotId(),
        manifestWriterProps);
  }

  protected RollingManifestWriter<DataFile> newRollingManifestWriter(PartitionSpec spec) {
    return new RollingManifestWriter<>(() -> newManifestWriter(spec), targetManifestSizeBytes);
  }

  protected RollingManifestWriter<DeleteFile> newRollingDeleteManifestWriter(PartitionSpec spec) {
    return new RollingManifestWriter<>(
        () -> newDeleteManifestWriter(spec), targetManifestSizeBytes);
  }

  private static Map<String, String> manifestWriterProperties(TableMetadata metadata) {
    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();

    String codec =
        metadata.property(
            TableProperties.MANIFEST_COMPRESSION, TableProperties.MANIFEST_COMPRESSION_DEFAULT);
    builder.put(TableProperties.AVRO_COMPRESSION, codec);

    String level =
        metadata.property(
            TableProperties.MANIFEST_COMPRESSION_LEVEL,
            TableProperties.MANIFEST_COMPRESSION_LEVEL_DEFAULT);
    if (level != null) {
      builder.put(TableProperties.AVRO_COMPRESSION_LEVEL, level);
    }

    return builder.build();
  }

  protected ManifestReader<DataFile> newManifestReader(ManifestFile manifest) {
    return ManifestFiles.read(manifest, ops.io(), ops.current().specsById());
  }

  protected ManifestReader<DeleteFile> newDeleteManifestReader(ManifestFile manifest) {
    return ManifestFiles.readDeleteManifest(manifest, ops.io(), ops.current().specsById());
  }

  protected long snapshotId() {
    if (snapshotId == null) {
      synchronized (this) {
        // only check ids that are already loaded: with lazily loaded snapshots, a collision with
        // an unloaded historical snapshot id is left to be detected when the commit is applied,
        // since checking here would force loading all snapshots for every new snapshot id
        while (snapshotId == null || ops.current().snapshotIfKnown(snapshotId) != null) {
          this.snapshotId = ops.newSnapshotId();
        }
      }
    }
    return snapshotId;
  }

  protected boolean canInheritSnapshotId() {
    return canInheritSnapshotId;
  }

  protected boolean cleanupAfterCommit() {
    return true;
  }

  /**
   * Builds a snapshot summary with manifest counts.
   *
   * @param manifests the list of manifests in the new snapshot
   * @param replacedManifestsCount the count of manifests that were replaced (rewritten)
   * @return a summary builder with manifest count metrics set
   */
  protected SnapshotSummary.Builder buildManifestCountSummary(
      List<ManifestFile> manifests, int replacedManifestsCount) {
    SnapshotSummary.Builder summaryBuilder = SnapshotSummary.builder();
    int manifestsCreated = 0;
    int manifestsKept = 0;

    for (ManifestFile manifest : manifests) {
      if (snapshotId() == manifest.snapshotId()) {
        manifestsCreated++;
      } else if (null != manifest.snapshotId()) {
        manifestsKept++;
      }
    }

    summaryBuilder.set(SnapshotSummary.CREATED_MANIFESTS_COUNT, String.valueOf(manifestsCreated));
    summaryBuilder.set(SnapshotSummary.KEPT_MANIFESTS_COUNT, String.valueOf(manifestsKept));
    summaryBuilder.set(
        SnapshotSummary.REPLACED_MANIFESTS_COUNT, String.valueOf(replacedManifestsCount));
    return summaryBuilder;
  }

  protected List<ManifestFile> writeDataManifests(Collection<DataFile> files, PartitionSpec spec) {
    return writeDataManifests(files, null /* inherit data seq */, spec);
  }

  protected List<ManifestFile> writeDataManifests(
      Collection<DataFile> files, Long dataSeq, PartitionSpec spec) {
    int groupCount = manifestWriterCount(writePoolParallelism, files.size());
    return ManifestFiles.writeParallel(
        files, groupCount, writePool(), group -> writeDataFileGroup(group, dataSeq, spec));
  }

  // Deletes uncommitted manifests; clears list if clearManifests and any deleted.
  protected void deleteUncommitted(
      Collection<ManifestFile> manifests, Set<ManifestFile> committed, boolean clearManifests) {
    boolean anyDeleted = false;
    for (ManifestFile manifest : manifests) {
      if (!committed.contains(manifest)) {
        deleteFile(manifest.path());
        anyDeleted = true;
      }
    }

    if (clearManifests && anyDeleted) {
      manifests.clear();
    }
  }

  private List<ManifestFile> writeDataFileGroup(
      Collection<DataFile> files, Long dataSeq, PartitionSpec spec) {
    RollingManifestWriter<DataFile> writer = newRollingManifestWriter(spec);

    try (RollingManifestWriter<DataFile> closableWriter = writer) {
      if (dataSeq != null) {
        files.forEach(file -> closableWriter.add(file, dataSeq));
      } else {
        files.forEach(closableWriter::add);
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to write data manifests");
    }

    return writer.toManifestFiles();
  }

  protected List<ManifestFile> writeDeleteManifests(
      Collection<DeleteFile> files, PartitionSpec spec) {
    int groupCount = manifestWriterCount(writePoolParallelism, files.size());
    return ManifestFiles.writeParallel(
        files, groupCount, writePool(), group -> writeDeleteFileGroup(group, spec));
  }

  private List<ManifestFile> writeDeleteFileGroup(
      Collection<DeleteFile> files, PartitionSpec spec) {
    RollingManifestWriter<DeleteFile> writer = newRollingDeleteManifestWriter(spec);

    try (RollingManifestWriter<DeleteFile> closableWriter = writer) {
      for (DeleteFile file : files) {
        if (file.dataSequenceNumber() != null) {
          closableWriter.add(file, file.dataSequenceNumber());
        } else {
          closableWriter.add(file);
        }
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to write delete manifests");
    }

    return writer.toManifestFiles();
  }

  /**
   * Calculates how many manifest writers can be used concurrently to handle the given number of
   * files without creating too small manifests.
   *
   * @param workerPoolSize the size of the available worker pool
   * @param fileCount the total number of files to be processed
   * @return the number of manifest writers that can be used concurrently
   */
  @VisibleForTesting
  static int manifestWriterCount(int workerPoolSize, int fileCount) {
    int limit = IntMath.divide(fileCount, MIN_FILE_GROUP_SIZE, RoundingMode.HALF_UP);
    return Math.max(1, Math.min(workerPoolSize, limit));
  }

  private ManifestFile withMetadata(ManifestFile manifest) {
    // a manifest with a snapshot id has its metadata, and is not cached: a commit to a v3 table
    // may assign first_row_id to a manifest that an earlier attempt saw without one
    return manifest.snapshotId() != null ? manifest : manifestsWithMetadata.get(manifest);
  }

  private static ManifestFile addMetadata(TableOperations ops, ManifestFile manifest) {
    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, ops.io(), ops.current().specsById())) {
      PartitionSummary stats = new PartitionSummary(ops.current().spec(manifest.partitionSpecId()));
      int addedFiles = 0;
      long addedRows = 0L;
      int existingFiles = 0;
      long existingRows = 0L;
      int deletedFiles = 0;
      long deletedRows = 0L;

      Long snapshotId = null;
      long maxSnapshotId = Long.MIN_VALUE;
      for (ManifestEntry<DataFile> entry : reader.entries()) {
        if (entry.snapshotId() > maxSnapshotId) {
          maxSnapshotId = entry.snapshotId();
        }

        switch (entry.status()) {
          case ADDED:
            addedFiles += 1;
            addedRows += entry.file().recordCount();
            if (snapshotId == null) {
              snapshotId = entry.snapshotId();
            }
            break;
          case EXISTING:
            existingFiles += 1;
            existingRows += entry.file().recordCount();
            break;
          case DELETED:
            deletedFiles += 1;
            deletedRows += entry.file().recordCount();
            if (snapshotId == null) {
              snapshotId = entry.snapshotId();
            }
            break;
        }

        stats.update(entry.file().partition());
      }

      if (snapshotId == null) {
        // if no files were added or deleted, use the largest snapshot ID in the manifest
        snapshotId = maxSnapshotId;
      }

      return new GenericManifestFile(
          manifest.path(),
          manifest.length(),
          manifest.partitionSpecId(),
          ManifestContent.DATA,
          manifest.sequenceNumber(),
          manifest.minSequenceNumber(),
          snapshotId,
          stats.summaries(),
          null,
          addedFiles,
          addedRows,
          existingFiles,
          existingRows,
          deletedFiles,
          deletedRows,
          null);

    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to read manifest: %s", manifest.path());
    }
  }

  private static void updateTotal(
      ImmutableMap.Builder<String, String> summaryBuilder,
      Map<String, String> previousSummary,
      String totalProperty,
      Map<String, String> currentSummary,
      String addedProperty,
      String deletedProperty) {
    String totalStr = previousSummary.get(totalProperty);
    if (totalStr != null) {
      try {
        long newTotal = Long.parseLong(totalStr);

        String addedStr = currentSummary.get(addedProperty);
        if (newTotal >= 0 && addedStr != null) {
          newTotal += Long.parseLong(addedStr);
        }

        String deletedStr = currentSummary.get(deletedProperty);
        if (newTotal >= 0 && deletedStr != null) {
          newTotal -= Long.parseLong(deletedStr);
        }

        if (newTotal >= 0) {
          summaryBuilder.put(totalProperty, String.valueOf(newTotal));
        }

      } catch (NumberFormatException e) {
        // ignore and do not add total
      }
    }
  }
}
