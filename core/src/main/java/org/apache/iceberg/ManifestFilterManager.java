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

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.expressions.StrictMetricsEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.ManifestFileUtil;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PartitionSet;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

abstract class ManifestFilterManager<F extends ContentFile<F>> {
  private static final Logger LOG = LoggerFactory.getLogger(ManifestFilterManager.class);
  private static final Joiner COMMA = Joiner.on(",");

  protected static class DeleteException extends ValidationException {
    private final String partition;

    private DeleteException(String partition) {
      super("Operation would delete existing data");
      this.partition = partition;
    }

    public String partition() {
      return partition;
    }
  }

  // the specs of the metadata a commit attempt applies to, which may have specs added since this
  // manager was created
  private final Supplier<Map<Integer, PartitionSpec>> specsById;
  private final PartitionSet deleteFilePartitions;
  private final Set<F> deleteFiles = newFileSet();
  // the files a caller named to delete (delete(F)), which deleteFiles holds with the files each
  // filtering deleted by a filter or a partition
  private final Set<F> namedFiles = newFileSet();
  private final Set<String> manifestsWithDeletes = Sets.newHashSet();
  private final PartitionSet dropPartitions;
  private final CharSequenceSet deletePaths = CharSequenceSet.empty();
  // whether the last filtering deleted every file and path named to delete: one the manifests it
  // filtered lack, it deleted nothing for
  private boolean deletedEveryNamedFile = true;
  // count of manifests that the last filtering rewrote with different manifest entry status
  private int replacedManifestsCount = 0;

  private Expression deleteExpression = Expressions.alwaysFalse();
  private long minSequenceNumber = 0;
  private boolean failAnyDelete = false;
  private boolean failMissingDeletePaths = false;
  private boolean caseSensitive = true;
  private boolean allDeletesReferenceManifests = true;
  // this is only being used for the DeleteManifestFilterManager to detect orphaned DVs for removed
  // data file paths
  private Set<String> removedDataFilePaths = Sets.newHashSet();

  // cache filtered manifests to avoid extra work when commits fail, with what a commit assigns
  // the manifest each was filtered from (assigned): a retried commit may carry a manifest under
  // its path with other numbers, a first row id a commit to a v3 table gave a manifest that an
  // earlier attempt filtered without one, or the sequence numbers that a retried transaction
  // gives a manifest an earlier commit of it wrote
  private final Map<ManifestFile, Pair<List<Long>, ManifestFile>> filteredManifests =
      Maps.newConcurrentMap();

  // tracking where files were deleted to validate retries quickly
  private final Map<ManifestFile, Pair<Set<F>, Integer>> filteredManifestResults =
      Maps.newConcurrentMap();

  private final Supplier<ExecutorService> workerPoolSupplier;

  protected ManifestFilterManager(
      Supplier<Map<Integer, PartitionSpec>> specsById, Supplier<ExecutorService> executorSupplier) {
    this.specsById = specsById;
    this.deleteFilePartitions = PartitionSet.create(specsById.get());
    this.dropPartitions = PartitionSet.create(specsById.get());
    this.workerPoolSupplier = executorSupplier;
  }

  protected abstract void deleteFile(String location);

  protected abstract ManifestWriter<F> newManifestWriter(PartitionSpec spec);

  protected abstract ManifestReader<F> newManifestReader(ManifestFile manifest);

  protected abstract Set<F> newFileSet();

  protected void failAnyDelete() {
    this.failAnyDelete = true;
  }

  protected void failMissingDeletePaths() {
    this.failMissingDeletePaths = true;
  }

  protected Set<F> filesToBeDeleted() {
    return deleteFiles;
  }

  /**
   * Add a filter to match files to delete. A file will be deleted if all of the rows it contains
   * match this or any other filter passed to this method.
   *
   * @param expr an expression to match rows.
   */
  protected void deleteByRowFilter(Expression expr) {
    Preconditions.checkNotNull(expr, "Cannot delete files using filter: null");
    invalidateFilteredCache();
    this.deleteExpression = Expressions.or(deleteExpression, expr);
    this.allDeletesReferenceManifests = false;
  }

  /** Add a partition tuple to drop from the table during the delete phase. */
  protected void dropPartition(int specId, StructLike partition) {
    Preconditions.checkNotNull(partition, "Cannot delete files in invalid partition: null");
    invalidateFilteredCache();
    dropPartitions.add(specId, partition);
    this.allDeletesReferenceManifests = false;
  }

  /**
   * Set the sequence number used to remove old delete files.
   *
   * <p>Delete files with a sequence number older than the given value will be removed. By setting
   * this to the sequence number of the oldest data file in the table, this will continuously remove
   * delete files that are no longer needed because deletes cannot match any existing rows in the
   * table.
   *
   * @param sequenceNumber a sequence number used to remove old delete files
   */
  protected void dropDeleteFilesOlderThan(long sequenceNumber) {
    Preconditions.checkArgument(
        sequenceNumber >= 0, "Invalid minimum data sequence number: %s", sequenceNumber);
    this.minSequenceNumber = sequenceNumber;
  }

  void caseSensitive(boolean newCaseSensitive) {
    this.caseSensitive = newCaseSensitive;
  }

  protected void removeDanglingDeletesFor(Set<DataFile> dataFiles) {
    this.removedDataFilePaths =
        dataFiles.stream().map(ContentFile::location).collect(Collectors.toSet());
  }

  /** Add a specific path to be deleted in the new snapshot. */
  void delete(F file) {
    Preconditions.checkNotNull(file, "Cannot delete file: null");
    invalidateFilteredCache();

    if (file.manifestLocation() == null) {
      this.allDeletesReferenceManifests = false;
    } else {
      manifestsWithDeletes.add(file.manifestLocation());
    }

    deleteFiles.add(file);
    namedFiles.add(file);
    deleteFilePartitions.add(file.specId(), file.partition());
  }

  /** Add a specific path to be deleted in the new snapshot. */
  void delete(CharSequence path) {
    Preconditions.checkNotNull(path, "Cannot delete file path: null");
    invalidateFilteredCache();
    this.allDeletesReferenceManifests = false;
    deletePaths.add(path);
  }

  /**
   * Whether the last {@link #filterManifests} deleted every file and path named to delete (each
   * {@code delete} of a file or a path): a name its manifests lack it deleted nothing for, where a
   * filtering of manifests that hold the file would delete it.
   */
  boolean deletedEveryNamedFile() {
    return deletedEveryNamedFile;
  }

  boolean containsDeletes() {
    return !deletePaths.isEmpty()
        || !deleteFiles.isEmpty()
        || deleteExpression != Expressions.alwaysFalse()
        || !dropPartitions.isEmpty();
  }

  /**
   * Filter deleted files out of a list of manifests.
   *
   * @param tableSchema the current table schema
   * @param manifests a list of manifests to be filtered
   * @return an array of filtered manifests
   */
  List<ManifestFile> filterManifests(Schema tableSchema, List<ManifestFile> manifests) {
    if (manifests == null || manifests.isEmpty()) {
      this.replacedManifestsCount = 0;
      this.deletedEveryNamedFile = namedFiles.isEmpty() && deletePaths.isEmpty();
      validateRequiredDeletes();
      return ImmutableList.of();
    }

    boolean trustManifestReferences = canTrustManifestReferences(manifests);
    ManifestFile[] filtered = new ManifestFile[manifests.size()];
    // open all of the manifest files in parallel, use index to avoid reordering
    Tasks.range(filtered.length)
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPoolSupplier.get())
        .run(
            index -> {
              ManifestFile manifest =
                  filterManifest(tableSchema, manifests.get(index), trustManifestReferences);
              filtered[index] = manifest;
            });

    // count the manifests replaced in this list, whether filtered now or by an earlier attempt
    int replaced = 0;
    for (int index = 0; index < filtered.length; index += 1) {
      if (!filtered[index].path().equals(manifests.get(index).path())) {
        replaced += 1;
      }
    }
    this.replacedManifestsCount = replaced;

    Set<F> deleted = deletedFiles(filtered);
    this.deletedEveryNamedFile = deletesEveryNamedFile(deleted);
    deleteFiles.addAll(deleted);

    validateRequiredDeletes(filtered);

    return Arrays.asList(filtered);
  }

  // Use the current set of referenced manifests as a source of truth when it's a subset of all
  // manifests and all removals which were performed reference manifests.
  // If a manifest without live files is not in the trusted referenced set, this means that the
  // manifest has no deleted entries and does not need to be rewritten.
  private boolean canTrustManifestReferences(List<ManifestFile> manifests) {
    Set<String> manifestLocations =
        manifests.stream().map(ManifestFile::path).collect(Collectors.toSet());
    return allDeletesReferenceManifests
        && !manifestsWithDeletes.isEmpty()
        && manifestLocations.containsAll(manifestsWithDeletes);
  }

  /**
   * Creates a snapshot summary builder with the files deleted from the set of filtered manifests.
   *
   * @param manifests a set of filtered manifests
   * @return a snapshot summary builder describing the files deleted from the filtered manifests
   */
  SnapshotSummary.Builder buildSummary(Iterable<ManifestFile> manifests) {
    SnapshotSummary.Builder summaryBuilder = SnapshotSummary.builder();

    for (ManifestFile manifest : manifests) {
      PartitionSpec manifestSpec = specsById.get().get(manifest.partitionSpecId());
      Pair<Set<F>, Integer> result = filteredManifestResults.get(manifest);
      if (result != null) {
        for (F file : result.first()) {
          summaryBuilder.deletedFile(manifestSpec, file);
        }
        summaryBuilder.incrementDuplicateDeletes(result.second());
      }
    }

    return summaryBuilder;
  }

  /**
   * Throws a {@link ValidationException} if any deleted file was not present in a filtered
   * manifest.
   *
   * @param manifests a set of filtered manifests
   */
  @SuppressWarnings("CollectionUndefinedEquality")
  private void validateRequiredDeletes(ManifestFile... manifests) {
    if (failMissingDeletePaths) {
      Set<F> deletedFiles = deletedFiles(manifests);
      ValidationException.check(
          deletedFiles.containsAll(deleteFiles),
          "Missing required files to delete: %s",
          COMMA.join(
              deleteFiles.stream()
                  .filter(f -> !deletedFiles.contains(f))
                  .map(ContentFile::location)
                  .collect(Collectors.toList())));

      CharSequenceSet deletedFilePaths =
          deletedFiles.stream()
              .map(ContentFile::location)
              .collect(Collectors.toCollection(CharSequenceSet::empty));

      ValidationException.check(
          deletedFilePaths.containsAll(deletePaths),
          "Missing required files to delete: %s",
          COMMA.join(Iterables.filter(deletePaths, path -> !deletedFilePaths.contains(path))));
    }
  }

  /** Whether {@code deleted}, the files a filtering deleted, holds every file and path named. */
  @SuppressWarnings("CollectionUndefinedEquality")
  private boolean deletesEveryNamedFile(Set<F> deleted) {
    if (!deleted.containsAll(namedFiles)) {
      return false;
    }

    if (deletePaths.isEmpty()) {
      return true;
    }

    CharSequenceSet deletedPaths =
        deleted.stream()
            .map(ContentFile::location)
            .collect(Collectors.toCollection(CharSequenceSet::empty));
    return deletedPaths.containsAll(deletePaths);
  }

  private Set<F> deletedFiles(ManifestFile[] manifests) {
    Set<F> deletedFiles = newFileSet();

    if (manifests != null) {
      for (ManifestFile manifest : manifests) {
        Pair<Set<F>, Integer> result = filteredManifestResults.get(manifest);
        if (result != null) {
          deletedFiles.addAll(result.first());
        }
      }
    }

    return deletedFiles;
  }

  /**
   * Returns the count of manifests that were replaced (rewritten) by the last call to {@link
   * #filterManifests(Schema, List)}.
   *
   * <p>A manifest is considered replaced when a new manifest was created to replace the original
   * one (i.e., the original manifest != filtered manifest). A retried commit counts only the
   * manifests of the list it filters, not those an earlier attempt filtered that are gone since.
   *
   * @return the count of replaced manifests
   */
  int replacedManifestsCount() {
    return replacedManifestsCount;
  }

  /**
   * Deletes filtered manifests that were created by this class, but are not in the committed
   * manifest set.
   *
   * @param committed the set of manifest files that were committed
   */
  void cleanUncommitted(Set<ManifestFile> committed) {
    // iterate over a copy of entries to avoid concurrent modification
    List<Map.Entry<ManifestFile, Pair<List<Long>, ManifestFile>>> filterEntries =
        Lists.newArrayList(filteredManifests.entrySet());

    for (Map.Entry<ManifestFile, Pair<List<Long>, ManifestFile>> entry : filterEntries) {
      // remove any new filtered manifests that aren't in the committed list
      ManifestFile filtered = entry.getValue().second();
      if (!committed.contains(filtered)) {
        uncache(entry.getKey(), filtered);
      }
    }
  }

  private void uncache(ManifestFile manifest, ManifestFile filtered) {
    // only delete if the filtered copy was created (manifest was replaced)
    if (!manifest.equals(filtered)) {
      deleteFile(filtered.path());
    }

    // remove the entry from the cache
    filteredManifests.remove(manifest);
    filteredManifestResults.remove(filtered);
  }

  /** The numbers a commit assigns a manifest, which a filtered copy of it carries. */
  private static List<Long> assigned(ManifestFile manifest) {
    return Lists.newArrayList(
        manifest.firstRowId(), manifest.sequenceNumber(), manifest.minSequenceNumber());
  }

  private void invalidateFilteredCache() {
    cleanUncommitted(SnapshotProducer.EMPTY_SET);
  }

  /**
   * @return a ManifestReader that is a filtered version of the input manifest.
   */
  private ManifestFile filterManifest(
      Schema tableSchema, ManifestFile manifest, boolean trustManifestReferences) {
    Pair<List<Long>, ManifestFile> cached = filteredManifests.get(manifest);
    if (cached != null) {
      if (cached.first().equals(assigned(manifest))) {
        return cached.second();
      }

      // filtered before a commit assigned the manifest a first row id or other sequence numbers
      uncache(manifest, cached.second());
    }

    if (!canContainDeletedFiles(manifest, trustManifestReferences)) {
      filteredManifests.put(manifest, Pair.of(assigned(manifest), manifest));
      return manifest;
    }

    try (ManifestReader<F> reader = newManifestReader(manifest)) {
      PartitionSpec spec = reader.spec();
      PartitionAndMetricsEvaluator evaluator =
          new PartitionAndMetricsEvaluator(tableSchema, spec, deleteExpression);
      // this assumes that the manifest doesn't have files to remove and streams through the
      // manifest without copying data. if a manifest does have a file to remove, this will break
      // out of the loop and move on to filtering the manifest.
      if (manifestHasDeletedFiles(evaluator, manifest, reader)) {
        return filterManifestWithDeletedFiles(evaluator, manifest, reader);
      } else {
        filteredManifests.put(manifest, Pair.of(assigned(manifest), manifest));
        return manifest;
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to close manifest: %s", manifest);
    }
  }

  private boolean canContainDeletedFiles(ManifestFile manifest, boolean trustManifestReferences) {
    if (hasNoLiveFiles(manifest)) {
      return false;
    }

    if (trustManifestReferences) {
      return manifestsWithDeletes.contains(manifest.path());
    }

    return canContainDroppedFiles(manifest)
        || canContainExpressionDeletes(manifest)
        || canContainDroppedPartitions(manifest);
  }

  private boolean hasNoLiveFiles(ManifestFile manifest) {
    return !manifest.hasAddedFiles() && !manifest.hasExistingFiles();
  }

  private boolean canContainExpressionDeletes(ManifestFile manifest) {
    if (deleteExpression != null && deleteExpression != Expressions.alwaysFalse()) {
      ManifestEvaluator manifestEvaluator =
          ManifestEvaluator.forRowFilter(
              deleteExpression, specsById.get().get(manifest.partitionSpecId()), caseSensitive);
      return manifestEvaluator.eval(manifest);
    }

    return false;
  }

  private boolean canContainDroppedPartitions(ManifestFile manifest) {
    if (!dropPartitions.isEmpty()) {
      return ManifestFileUtil.canContainAny(manifest, dropPartitions, specsById.get());
    }

    return false;
  }

  private boolean canContainDroppedFiles(ManifestFile manifest) {
    if (!deletePaths.isEmpty()) {
      return true;
    }

    if (!deleteFiles.isEmpty()
        && ManifestFileUtil.canContainAny(manifest, deleteFilePartitions, specsById.get())) {
      return true;
    }

    // a deletion vector of a removed data file may be in any delete manifest
    if (!removedDataFilePaths.isEmpty()) {
      return true;
    }

    return false;
  }

  @SuppressWarnings({"CollectionUndefinedEquality", "checkstyle:CyclomaticComplexity"})
  private boolean manifestHasDeletedFiles(
      PartitionAndMetricsEvaluator evaluator, ManifestFile manifest, ManifestReader<F> reader) {
    if (manifestsWithDeletes.contains(manifest.path())) {
      return true;
    }

    boolean isDelete = reader.isDeleteManifestReader();

    try (CloseableIterable<ManifestEntry<F>> liveEntries = reader.liveEntries()) {
      for (ManifestEntry<F> entry : liveEntries) {
        F file = entry.file();
        boolean markedForDelete =
            deletePaths.contains(file.location())
                || deleteFiles.contains(file)
                || dropPartitions.contains(file.specId(), file.partition())
                || (isDelete
                    && entry.isLive()
                    && entry.dataSequenceNumber() > 0
                    && entry.dataSequenceNumber() < minSequenceNumber)
                || (isDelete && isDanglingDV((DeleteFile) file));

        if (markedForDelete || evaluator.rowsMightMatch(file)) {
          boolean allRowsMatch = markedForDelete || evaluator.rowsMustMatch(file);
          ValidationException.check(
              allRowsMatch || isDelete, // ignore delete files where some records may not match the
              // expression
              "Cannot delete file where some, but not all, rows match filter %s: %s",
              this.deleteExpression,
              file.location());

          if (allRowsMatch) {
            if (failAnyDelete) {
              throw new DeleteException(reader.spec().partitionToPath(file.partition()));
            }

            // as soon as a deleted file is detected, stop scanning
            return true;
          }
        }
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to close manifest entries: %s", manifest);
    }

    return false;
  }

  private boolean isDanglingDV(DeleteFile file) {
    return ContentFileUtil.isDV(file) && removedDataFilePaths.contains(file.referencedDataFile());
  }

  @SuppressWarnings({"CollectionUndefinedEquality", "checkstyle:CyclomaticComplexity"})
  private ManifestFile filterManifestWithDeletedFiles(
      PartitionAndMetricsEvaluator evaluator, ManifestFile manifest, ManifestReader<F> reader) {
    boolean isDelete = reader.isDeleteManifestReader();
    // when this point is reached, there is at least one file that will be deleted in the
    // manifest. produce a copy of the manifest with all deleted files removed.
    Set<F> deletedFiles = newFileSet();
    AtomicInteger duplicateDeleteCount = new AtomicInteger(0);

    try {
      ManifestWriter<F> writer = newManifestWriter(reader.spec());
      try (CloseableIterable<ManifestEntry<F>> liveEntries = reader.liveEntries()) {
        liveEntries.forEach(
            entry -> {
              F file = entry.file();
              boolean isDanglingDV = isDelete && isDanglingDV((DeleteFile) file);
              boolean markedForDelete =
                  isDanglingDV
                      || deletePaths.contains(file.location())
                      || deleteFiles.contains(file)
                      || dropPartitions.contains(file.specId(), file.partition())
                      || (isDelete
                          && entry.isLive()
                          && entry.dataSequenceNumber() > 0
                          && entry.dataSequenceNumber() < minSequenceNumber);
              if (markedForDelete || evaluator.rowsMightMatch(file)) {
                boolean allRowsMatch = markedForDelete || evaluator.rowsMustMatch(file);
                ValidationException.check(
                    allRowsMatch
                        || isDelete, // ignore delete files where some records may not match
                    // the expression
                    "Cannot delete file where some, but not all, rows match filter %s: %s",
                    this.deleteExpression,
                    file.location());

                if (allRowsMatch) {
                  writer.delete(entry);
                  F fileCopy = file.copyWithoutStats();

                  if (deletedFiles.contains(file)) {
                    LOG.warn(
                        "Deleting a duplicate path from manifest {}: {}",
                        manifest.path(),
                        file.location());
                    duplicateDeleteCount.incrementAndGet();
                  } else {
                    // only add the file to deletes if it is a new delete
                    // this keeps the snapshot summary accurate for non-duplicate data
                    deletedFiles.add(fileCopy);
                  }
                } else {
                  writer.existing(entry);
                }

              } else {
                writer.existing(entry);
              }
            });
      } catch (IOException e) {
        throw new RuntimeIOException(e, "Failed to close manifest entries: %s", manifest);
      } finally {
        writer.close();
      }

      // return the filtered manifest as a reader
      ManifestFile filtered = writer.toManifestFile();

      // update caches
      filteredManifests.put(manifest, Pair.of(assigned(manifest), filtered));
      filteredManifestResults.put(filtered, Pair.of(deletedFiles, duplicateDeleteCount.get()));

      return filtered;

    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to close manifest writer");
    }
  }

  // an evaluator that checks whether rows in a file may/must match a given expression
  // this class first partially evaluates the provided expression using the partition tuple
  // and then checks the remaining part of the expression using metrics evaluators
  private class PartitionAndMetricsEvaluator {
    private final Schema tableSchema;
    private final ResidualEvaluator residualEvaluator;
    private final StructLikeMap<Pair<InclusiveMetricsEvaluator, StrictMetricsEvaluator>>
        metricsEvaluators;

    PartitionAndMetricsEvaluator(Schema tableSchema, PartitionSpec spec, Expression expr) {
      this.tableSchema = tableSchema;
      this.residualEvaluator = ResidualEvaluator.of(spec, expr, caseSensitive);
      this.metricsEvaluators = StructLikeMap.create(spec.partitionType());
    }

    boolean rowsMightMatch(F file) {
      Pair<InclusiveMetricsEvaluator, StrictMetricsEvaluator> evaluators = metricsEvaluators(file);
      InclusiveMetricsEvaluator inclusiveMetricsEvaluator = evaluators.first();
      return inclusiveMetricsEvaluator.eval(file);
    }

    boolean rowsMustMatch(F file) {
      Pair<InclusiveMetricsEvaluator, StrictMetricsEvaluator> evaluators = metricsEvaluators(file);
      StrictMetricsEvaluator strictMetricsEvaluator = evaluators.second();
      return strictMetricsEvaluator.eval(file);
    }

    private Pair<InclusiveMetricsEvaluator, StrictMetricsEvaluator> metricsEvaluators(F file) {
      // ResidualEvaluator removes predicates in the expression using strict/inclusive projections
      // if strict projection returns true -> the pred would return true -> replace the pred with
      // true
      // if inclusive projection returns false -> the pred would return false -> replace the pred
      // with false
      // otherwise, keep the original predicate and proceed to other predicates in the expression
      // in other words, ResidualEvaluator returns a part of the expression that needs to be
      // evaluated
      // for rows in the given partition using metrics
      PartitionData partition = (PartitionData) file.partition();
      if (!metricsEvaluators.containsKey(partition)) {
        Expression residual = residualEvaluator.residualFor(partition);
        InclusiveMetricsEvaluator inclusive =
            new InclusiveMetricsEvaluator(tableSchema, residual, caseSensitive);
        StrictMetricsEvaluator strict =
            new StrictMetricsEvaluator(tableSchema, residual, caseSensitive);

        metricsEvaluators.put(
            partition.copy(), // The partition may be a re-used container so a copy is required
            Pair.of(inclusive, strict));
      }
      return metricsEvaluators.get(partition);
    }
  }
}
