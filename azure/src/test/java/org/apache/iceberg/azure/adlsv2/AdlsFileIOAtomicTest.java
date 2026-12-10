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
package org.apache.iceberg.azure.adlsv2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.BlobType;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CAS;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.io.SupportsAtomicOperationsContractTest;
import org.apache.iceberg.relocated.com.google.common.base.Throwables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * ADLS implementation of the {@link SupportsAtomicOperationsContractTest}, in the blob type {@code
 * ADLS_ATOMIC_BLOB_TYPE} names ({@link AzureProperties#ADLS_ATOMIC_BLOB_TYPE}; by default the
 * account's: Block Blobs without a hierarchical namespace, which take no APPEND, else Append
 * Blobs).
 */
public class AdlsFileIOAtomicTest extends SupportsAtomicOperationsContractTest {

  private static String runId;
  private static Map<String, String> properties;
  private static String account;
  private static String container;
  private static String sasToken;

  @BeforeAll
  static void initStorage() {
    runId = UUID.randomUUID().toString();
    String acct = System.getenv("AZURE_STORAGE_ACCOUNT");
    if (acct != null && !acct.isBlank()) {
      account = acct;
      container = System.getenv("AZURE_TEST_CONTAINER");
      sasToken = System.getenv("AZURE_STORAGE_SAS_TOKEN");
      if (container == null || container.isBlank() || sasToken == null || sasToken.isBlank()) {
        throw new IllegalStateException(
            "AZURE_STORAGE_ACCOUNT is set but AZURE_TEST_CONTAINER and/or "
                + "AZURE_STORAGE_SAS_TOKEN are not.");
      }
      properties = Maps.newHashMap();
      properties.put(
          AzureProperties.ADLS_SAS_TOKEN_PREFIX + account + ".dfs.core.windows.net", sasToken);
      String blobType = System.getenv("ADLS_ATOMIC_BLOB_TYPE");
      if (blobType != null && !blobType.isBlank()) {
        properties.put(AzureProperties.ADLS_ATOMIC_BLOB_TYPE, blobType);
      }
    }
  }

  @BeforeEach
  void requireCredentials() {
    Assumptions.assumeTrue(
        properties != null,
        "ADLS not available - set AZURE_STORAGE_ACCOUNT, AZURE_STORAGE_SAS_TOKEN, AZURE_TEST_CONTAINER");
  }

  @Override
  protected SupportsAtomicOperations newFileIO() {
    return new ADLSFileIO(properties);
  }

  @Override
  protected int segmentLimit() {
    return 50_000;
  }

  @Override
  protected String randomLocation(String slug) {
    return String.format(
        "abfs://%s@%s.dfs.core.windows.net/%s/%s-%s",
        container, account, runId, slug, UUID.randomUUID());
  }

  // ─── ADLS-specific behavior tests (read-side ifMatch on InputFile snapshots) ────────────────

  /**
   * Sanity check the basic non-atomic write/read/delete path through {@link ADLSFileIO}. The atomic
   * path is exercised by the inherited contract tests; this guards against regressions in the
   * plumbing that doesn't depend on {@link org.apache.iceberg.io.AtomicOutputFile.Strategy}.
   */
  @Test
  void basicFileOperations() throws IOException {
    String location = randomLocation("basic");
    SupportsAtomicOperations io = newFileIO();

    OutputFile outputFile = ((ADLSFileIO) io).newOutputFile(location);
    try (OutputStream out = outputFile.create()) {
      out.write(123);
    }

    InputFile inputFile = io.newInputFile(location);
    try (InputStream in = inputFile.newStream()) {
      assertThat(in.read()).isEqualTo(123);
    }

    io.deleteFile(location);
  }

  /**
   * ADLS-specific: an {@link InputFile} snapshot pins the etag it observed; subsequent reads
   * through the same InputFile fail as {@link SupportsAtomicOperations.StaleReadException}, from
   * the service's {@link BlobErrorCode#CONDITION_NOT_MET}, once the live object's etag changes.
   * Verifies a stale-snapshot read is detected even when the snapshot was taken before a non-atomic
   * {@code createOrOverwrite} replaces the bytes.
   */
  @Test
  void inputFileSnapshotRejectsReadAfterNonAtomicOverwrite() throws IOException {
    Random random = new Random();
    String location = randomLocation("read-snapshot");
    ADLSFileIO io = (ADLSFileIO) newFileIO();
    byte[] expected = new byte[1024 * 1024];
    random.nextBytes(expected);

    OutputFile out = io.newOutputFile(location);
    try (OutputStream os = out.createOrOverwrite()) {
      IOUtil.writeFully(os, ByteBuffer.wrap(expected));
    }

    InputFile in = io.newInputFile(location);
    assertThat(in.exists()).isTrue();
    byte[] actual = new byte[1024 * 1024];
    try (InputStream is = in.newStream()) {
      IOUtil.readFully(is, actual, 0, actual.length);
    }
    assertThat(actual).isEqualTo(expected);

    // Non-atomic overwrite via createOrOverwrite — bypasses CAS but bumps the etag.
    OutputFile overwrite = io.newOutputFile(in);
    byte[] overbytes = new byte[1024 * 1024];
    random.nextBytes(overbytes);
    try (OutputStream os = overwrite.createOrOverwrite()) {
      IOUtil.writeFully(os, ByteBuffer.wrap(overbytes));
    }

    SupportsAtomicOperations.StaleReadException stale =
        Assertions.assertThrows(
            SupportsAtomicOperations.StaleReadException.class,
            () -> {
              try (InputStream is = in.newStream()) {
                IOUtil.readFully(is, actual, 0, actual.length);
              }
            });
    // the service's 412, directly or through the IOException the SDK's stream wraps it in
    assertThat(stale).hasRootCauseInstanceOf(BlobStorageException.class);
    assertThat(((BlobStorageException) Throwables.getRootCause(stale)).getErrorCode())
        .isEqualTo(BlobErrorCode.CONDITION_NOT_MET);

    // A freshly resolved InputFile reads the latest bytes successfully.
    try (InputStream is = io.newInputFile(location).newStream()) {
      IOUtil.readFully(is, actual, 0, actual.length);
    }
    assertThat(actual).isEqualTo(overbytes);
  }

  // ─── ADLS Append Blob behavior tests ─────────────────────────────────────────────────────────
  //
  // ADLSOutputFile appends with one conditional AppendBlock and replaces by renaming a staged temp
  // Append Blob onto the target. These pin the properties that design is chosen for; they are not
  // part of the cross-provider contract.

  /**
   * Writers racing from one snapshot, half appending and half replacing: exactly one commits, and
   * the file holds exactly what that writer wrote. Repeated a few rounds.
   */
  @Test
  void mixedAppendAndCasRaceLeavesOneWinner() throws Exception {
    Assumptions.assumeTrue(
        supportsAppend(), "atomic writes keep Block Blobs, which take no APPEND");
    String location = randomLocation("mixed-race");
    SupportsAtomicOperations io = newFileIO();
    int writers = 8;
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    try {
      InputFile current = createAtomically(io, location, "base|".getBytes(StandardCharsets.UTF_8));
      for (int round = 0; round < 3; round++) {
        ADLSInputFile snapshot = (ADLSInputFile) io.newInputFile(location);
        byte[] before = read(snapshot);
        snapshot.conditions(); // pin the ETag before the writers share the snapshot
        CyclicBarrier start = new CyclicBarrier(writers);
        List<Future<byte[]>> results = Lists.newArrayList();
        for (int w = 0; w < writers; w++) {
          boolean append = w % 2 == 0;
          byte[] payload =
              ((append ? "app-" : "cas-") + round + "-" + w + "|").getBytes(StandardCharsets.UTF_8);
          results.add(
              pool.submit(
                  () -> {
                    AtomicOutputFile out = io.newOutputFile(snapshot);
                    AtomicOutputFile.Strategy strategy =
                        append ? AtomicOutputFile.Strategy.APPEND : AtomicOutputFile.Strategy.CAS;
                    CAS token = out.prepare(() -> new ByteArrayInputStream(payload), strategy);
                    start.await();
                    try {
                      out.writeAtomic(token, () -> new ByteArrayInputStream(payload));
                    } catch (SupportsAtomicOperations.CASException
                        | SupportsAtomicOperations.AppendException e) {
                      return null;
                    }
                    return append ? concat(before, payload) : payload;
                  }));
        }
        List<byte[]> committed = Lists.newArrayList();
        for (Future<byte[]> result : results) {
          byte[] expected = result.get();
          if (expected != null) {
            committed.add(expected);
          }
        }
        assertThat(committed).as("writers that committed in round %s", round).hasSize(1);
        current = io.newInputFile(location);
        assertThat(read(current)).isEqualTo(committed.get(0));
      }
    } finally {
      pool.shutdownNow();
      io.deleteFile(location);
    }
  }

  /** A CAS that loses its race deletes its staged temp: nothing but the target is left behind. */
  @Test
  void lostCasLeavesNoTemp() throws IOException {
    Assumptions.assumeTrue(supportsAppend(), "a Block Blob CAS stages no temp");
    String location = randomLocation("lost-cas");
    SupportsAtomicOperations io = newFileIO();
    try {
      InputFile created = createAtomically(io, location, "v1".getBytes(StandardCharsets.UTF_8));
      AtomicOutputFile winner = io.newOutputFile(created);
      AtomicOutputFile loser = io.newOutputFile(created);
      byte[] v2 = "v2".getBytes(StandardCharsets.UTF_8);
      byte[] v3 = "v3".getBytes(StandardCharsets.UTF_8);
      CAS winnerToken =
          winner.prepare(() -> new ByteArrayInputStream(v2), AtomicOutputFile.Strategy.CAS);
      CAS loserToken =
          loser.prepare(() -> new ByteArrayInputStream(v3), AtomicOutputFile.Strategy.CAS);
      winner.writeAtomic(winnerToken, () -> new ByteArrayInputStream(v2));
      assertThatThrownBy(() -> loser.writeAtomic(loserToken, () -> new ByteArrayInputStream(v3)))
          .isInstanceOf(SupportsAtomicOperations.CASException.class);

      assertThat(read(io.newInputFile(location))).isEqualTo(v2);

      String dir = location.substring(0, location.lastIndexOf('/'));
      List<String> names = Lists.newArrayList();
      try {
        ((ADLSFileIO) io).listPrefix(dir).forEach(info -> names.add(info.location()));
      } catch (DataLakeStorageException e) {
        // Listing needs a container-scoped SAS (srt=c); an object-scoped one cannot check this.
        Assumptions.assumeTrue(
            e.getStatusCode() != 403, "credentials cannot list " + dir + ": " + e.getErrorCode());
        throw e;
      }
      assertThat(names).noneMatch(name -> name.contains(".cas-"));
    } finally {
      io.deleteFile(location);
    }
  }

  /**
   * A file written through the Data Lake API (createOrOverwrite) is not an Append Blob. An APPEND
   * onto it fails with the service's error rather than {@link
   * SupportsAtomicOperations.AppendException}, so a caller does not retry it forever; a CAS turns
   * it into an Append Blob, and appends work from there.
   */
  @Test
  void dataLakeWrittenFileAcceptsAppendsAfterCas() throws IOException {
    Assumptions.assumeTrue(
        supportsAppend(), "atomic writes keep Block Blobs, which take no APPEND");
    String location = randomLocation("dfs-then-cas");
    ADLSFileIO io = (ADLSFileIO) newFileIO();
    try {
      try (OutputStream out = io.newOutputFile(location).createOrOverwrite()) {
        out.write("seed|".getBytes(StandardCharsets.UTF_8));
      }
      InputFile seeded = io.newInputFile(location);
      byte[] rec = "rec|".getBytes(StandardCharsets.UTF_8);
      AtomicOutputFile append = io.newOutputFile(seeded);
      CAS appendToken =
          append.prepare(() -> new ByteArrayInputStream(rec), AtomicOutputFile.Strategy.APPEND);
      assertThatThrownBy(() -> append.writeAtomic(appendToken, () -> new ByteArrayInputStream(rec)))
          .isInstanceOf(BlobStorageException.class)
          .satisfies(
              e ->
                  assertThat(((BlobStorageException) e).getErrorCode())
                      .isEqualTo(BlobErrorCode.INVALID_BLOB_TYPE));

      byte[] ckpt = "ckpt|".getBytes(StandardCharsets.UTF_8);
      // a CAS replaces the version its snapshot saw
      InputFile live = io.newInputFile(location);
      live.getLength();
      AtomicOutputFile replace = io.newOutputFile(live);
      CAS casToken =
          replace.prepare(() -> new ByteArrayInputStream(ckpt), AtomicOutputFile.Strategy.CAS);
      InputFile replaced = replace.writeAtomic(casToken, () -> new ByteArrayInputStream(ckpt));

      AtomicOutputFile next = io.newOutputFile(replaced);
      CAS nextToken =
          next.prepare(() -> new ByteArrayInputStream(rec), AtomicOutputFile.Strategy.APPEND);
      InputFile appended = next.writeAtomic(nextToken, () -> new ByteArrayInputStream(rec));
      assertThat(read(appended)).isEqualTo(concat(ckpt, rec));
    } finally {
      io.deleteFile(location);
    }
  }

  /**
   * A CREATE is a Block Blob, which takes no AppendBlock: an APPEND to it fails with the service's
   * 409 InvalidBlobType, not an {@link SupportsAtomicOperations.AppendException} a caller would
   * retry, and leaves it as it was.
   */
  @Test
  void aCreateWritesABlockBlob() throws IOException {
    Assumptions.assumeTrue(
        supportsAppend(), "atomic writes keep Block Blobs, which take no APPEND");
    String location = randomLocation("create-block-blob");
    ADLSFileIO io = (ADLSFileIO) newFileIO();
    try {
      byte[] page = "page".getBytes(StandardCharsets.UTF_8);
      AtomicOutputFile out = io.newOutputFile(io.newInputFile(location));
      InputFile created =
          out.writeAtomic(
              out.prepare(() -> new ByteArrayInputStream(page), AtomicOutputFile.Strategy.CREATE),
              () -> new ByteArrayInputStream(page));
      assertThat(
              ADLSOutputFile.blockBlob(((ADLSInputFile) created).fileClient())
                  .getProperties()
                  .getBlobType())
          .isEqualTo(BlobType.BLOCK_BLOB);

      byte[] rec = "rec".getBytes(StandardCharsets.UTF_8);
      AtomicOutputFile append = io.newOutputFile(created);
      CAS token =
          append.prepare(() -> new ByteArrayInputStream(rec), AtomicOutputFile.Strategy.APPEND);
      assertThatThrownBy(() -> append.writeAtomic(token, () -> new ByteArrayInputStream(rec)))
          .isInstanceOf(BlobStorageException.class)
          .satisfies(
              e ->
                  assertThat(((BlobStorageException) e).getErrorCode())
                      .isEqualTo(BlobErrorCode.INVALID_BLOB_TYPE));
      assertThat(read(io.newInputFile(location))).isEqualTo(page);
    } finally {
      io.deleteFile(location);
    }
  }

  /**
   * Writers creating one name at once land exactly one, and the object is that writer's: 16
   * writers, each its own FileIO, a few rounds. Readers polling the name as it is created find no
   * object or the whole of it, never a part: the payload is larger than one AppendBlock or one
   * block of a Data Lake read.
   */
  @Test
  void aCreateRaceLandsOneWholeObject() throws Exception {
    int writers = 16;
    int readers = 4;
    ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
    try {
      for (int round = 0; round < 3; round++) {
        String location = randomLocation("create-race-whole-" + round);
        List<byte[]> payloads = Lists.newArrayList();
        for (int w = 0; w < writers; w++) {
          byte[] payload = new byte[(5 << 20) + w];
          new Random(round * 100L + w).nextBytes(payload);
          payloads.add(payload);
        }
        CyclicBarrier start = new CyclicBarrier(writers + readers);
        java.util.concurrent.atomic.AtomicBoolean done =
            new java.util.concurrent.atomic.AtomicBoolean(false);
        List<Future<Integer>> results = Lists.newArrayList();
        for (int w = 0; w < writers; w++) {
          int writer = w;
          results.add(
              pool.submit(
                  () -> {
                    SupportsAtomicOperations own = newFileIO();
                    AtomicOutputFile out = own.newOutputFile(own.newInputFile(location));
                    byte[] payload = payloads.get(writer);
                    CAS token =
                        out.prepare(
                            () -> new ByteArrayInputStream(payload),
                            AtomicOutputFile.Strategy.CREATE);
                    start.await();
                    try {
                      out.writeAtomic(token, () -> new ByteArrayInputStream(payload));
                      return writer;
                    } catch (SupportsAtomicOperations.CASException e) {
                      return -1;
                    }
                  }));
        }
        List<Future<List<Integer>>> seen = Lists.newArrayList();
        for (int r = 0; r < readers; r++) {
          seen.add(
              pool.submit(
                  () -> {
                    SupportsAtomicOperations own = newFileIO();
                    List<Integer> lengths = Lists.newArrayList();
                    start.await();
                    while (!done.get()) {
                      try {
                        byte[] bytes = read(own.newInputFile(location));
                        assertThat(payloads).as("a read during the race").contains(bytes);
                        lengths.add(bytes.length);
                      } catch (org.apache.iceberg.exceptions.NotFoundException
                          | DataLakeStorageException e) {
                        lengths.add(-1);
                      }
                    }
                    return lengths;
                  }));
        }
        int winner = -1;
        for (Future<Integer> result : results) {
          int landed = result.get();
          if (landed >= 0) {
            assertThat(winner).as("writers that landed in round %s", round).isEqualTo(-1);
            winner = landed;
          }
        }
        done.set(true);
        for (Future<List<Integer>> reads : seen) {
          reads.get();
        }
        assertThat(winner).as("a writer landed in round %s", round).isNotEqualTo(-1);
        assertThat(read(newFileIO().newInputFile(location))).isEqualTo(payloads.get(winner));
        newFileIO().deleteFile(location);
      }
    } finally {
      pool.shutdownNow();
    }
  }

  // ─── ADLS Block Blob behavior tests ──────────────────────────────────────────────────────────
  //
  // Where atomic writes keep Block Blobs, a CAS is one Put Blob and nothing appends.

  /**
   * By default the account decides: Block Blobs on an account without a hierarchical namespace,
   * where no rename is atomic, else Append Blobs; the FileIO asks the account once.
   */
  @Test
  void byDefaultTheAccountChoosesTheBlobType() {
    Map<String, String> auto = Maps.newHashMap(properties);
    auto.remove(AzureProperties.ADLS_ATOMIC_BLOB_TYPE);
    ADLSFileIO io = new ADLSFileIO(auto);
    String location = randomLocation("auto");
    boolean hierarchical =
        new com.azure.storage.blob.BlobServiceClientBuilder()
            .endpoint("https://" + account + ".blob.core.windows.net")
            .sasToken(sasToken)
            .buildClient()
            .getAccountInfo()
            .isHierarchicalNamespaceEnabled();
    assertThat(io.supportsAppend(location)).isEqualTo(hierarchical);
    assertThat(io.supportsAppend()).as("by location, not for every one").isFalse();
    assertThat(io.maxAppendBytes(location) > 0).isEqualTo(hierarchical);
  }

  /**
   * A Block Blob CAS is one Put Blob: the object is a Block Blob after it, and an APPEND to it is
   * refused before anything is sent, leaving it as it was.
   */
  @Test
  void aBlockBlobCasLeavesABlockBlobThatTakesNoAppend() throws IOException {
    Assumptions.assumeFalse(supportsAppend(), "atomic writes keep Append Blobs");
    String location = randomLocation("block-cas");
    ADLSFileIO io = (ADLSFileIO) newFileIO();
    try {
      InputFile created = createAtomically(io, location, "v1|".getBytes(StandardCharsets.UTF_8));
      byte[] v2 = "v2|".getBytes(StandardCharsets.UTF_8);
      AtomicOutputFile out = io.newOutputFile(created);
      InputFile replaced =
          out.writeAtomic(
              out.prepare(() -> new ByteArrayInputStream(v2), AtomicOutputFile.Strategy.CAS),
              () -> new ByteArrayInputStream(v2));
      assertThat(
              ADLSOutputFile.blockBlob(((ADLSInputFile) replaced).fileClient())
                  .getProperties()
                  .getBlobType())
          .isEqualTo(BlobType.BLOCK_BLOB);

      AtomicOutputFile append = io.newOutputFile(replaced);
      assertThatThrownBy(
              () ->
                  append.prepare(
                      () -> new ByteArrayInputStream(v2), AtomicOutputFile.Strategy.APPEND))
          .isInstanceOf(UnsupportedOperationException.class);
      assertThat(read(io.newInputFile(location))).isEqualTo(v2);
    } finally {
      io.deleteFile(location);
    }
  }

  /**
   * A Block Blob CAS onto an Append Blob (an append-blob CAS's object) is refused, sent once
   * ({@link SupportsAtomicOperations.StorageRefusedException}: Azure answers 409 InvalidBlobType
   * however often it is sent), and leaves the object as it was.
   */
  @Test
  void aBlockBlobCasOntoAnAppendBlobIsRefused() throws IOException {
    Assumptions.assumeFalse(supportsAppend(), "atomic writes keep Append Blobs");
    String location = randomLocation("block-cas-onto-append");
    ADLSFileIO io = (ADLSFileIO) newFileIO();
    try {
      ADLSInputFile file = (ADLSInputFile) io.newInputFile(location);
      com.azure.storage.blob.specialized.AppendBlobClient appendBlob =
          ADLSOutputFile.appendBlob(file.fileClient());
      appendBlob.create();
      appendBlob.appendBlock(new ByteArrayInputStream(new byte[] {1, 2, 3}), 3);
      InputFile seen = io.newInputFile(location);
      seen.getLength();
      byte[] replacement = "replacement".getBytes(StandardCharsets.UTF_8);
      AtomicOutputFile out = io.newOutputFile(seen);
      assertThatThrownBy(
              () ->
                  out.writeAtomic(
                      out.prepare(
                          () -> new ByteArrayInputStream(replacement),
                          AtomicOutputFile.Strategy.CAS),
                      () -> new ByteArrayInputStream(replacement)))
          .isInstanceOf(SupportsAtomicOperations.StorageRefusedException.class)
          .hasMessageContaining("InvalidBlobType");
      assertThat(read(io.newInputFile(location))).isEqualTo(new byte[] {1, 2, 3});
    } finally {
      io.deleteFile(location);
    }
  }

  /**
   * Writers replacing one version by Block Blob CAS while readers poll it: exactly one lands each
   * round, the object is its bytes, and every read is one whole version, or fails as stale where a
   * replace landed between its requests (payloads larger than one block of a Data Lake read).
   */
  @Test
  void aBlockBlobCasRaceLandsOneWholeObject() throws Exception {
    Assumptions.assumeFalse(supportsAppend(), "atomic writes keep Append Blobs");
    int writers = 8;
    int readers = 4;
    String location = randomLocation("block-cas-race");
    ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
    try {
      List<byte[]> versions = new java.util.concurrent.CopyOnWriteArrayList<>();
      byte[] base = "base".getBytes(StandardCharsets.UTF_8);
      versions.add(base);
      createAtomically(newFileIO(), location, base);
      for (int round = 0; round < 3; round++) {
        InputFile snapshot = newFileIO().newInputFile(location);
        snapshot.getLength();
        List<byte[]> payloads = Lists.newArrayList();
        for (int w = 0; w < writers; w++) {
          byte[] payload = new byte[(5 << 20) + w];
          new Random(round * 100L + w).nextBytes(payload);
          payloads.add(payload);
          versions.add(payload);
        }
        CyclicBarrier start = new CyclicBarrier(writers + readers);
        java.util.concurrent.atomic.AtomicBoolean done =
            new java.util.concurrent.atomic.AtomicBoolean(false);
        List<Future<Integer>> results = Lists.newArrayList();
        for (int w = 0; w < writers; w++) {
          int writer = w;
          results.add(
              pool.submit(
                  () -> {
                    SupportsAtomicOperations own = newFileIO();
                    AtomicOutputFile out = own.newOutputFile(snapshot);
                    byte[] payload = payloads.get(writer);
                    CAS token =
                        out.prepare(
                            () -> new ByteArrayInputStream(payload), AtomicOutputFile.Strategy.CAS);
                    start.await();
                    try {
                      out.writeAtomic(token, () -> new ByteArrayInputStream(payload));
                      return writer;
                    } catch (SupportsAtomicOperations.CASException e) {
                      return -1;
                    }
                  }));
        }
        List<Future<Integer>> seen = Lists.newArrayList();
        for (int r = 0; r < readers; r++) {
          seen.add(
              pool.submit(
                  () -> {
                    SupportsAtomicOperations own = newFileIO();
                    int reads = 0;
                    start.await();
                    while (!done.get()) {
                      byte[] bytes;
                      try {
                        bytes = read(own.newInputFile(location));
                      } catch (SupportsAtomicOperations.StaleReadException e) {
                        // a replace landed between the read's requests (4 MiB each): it reads
                        // again, as the log does
                        continue;
                      }
                      assertThat(versions.stream().anyMatch(v -> Arrays.equals(v, bytes)))
                          .as("a read during the race is a whole version")
                          .isTrue();
                      reads += 1;
                    }
                    return reads;
                  }));
        }
        int winner = -1;
        for (Future<Integer> result : results) {
          int landed = result.get();
          if (landed >= 0) {
            assertThat(winner).as("writers that landed in round %s", round).isEqualTo(-1);
            winner = landed;
          }
        }
        done.set(true);
        for (Future<Integer> reads : seen) {
          reads.get();
        }
        assertThat(winner).as("a writer landed in round %s", round).isNotEqualTo(-1);
        assertThat(read(newFileIO().newInputFile(location))).isEqualTo(payloads.get(winner));
      }
    } finally {
      pool.shutdownNow();
      newFileIO().deleteFile(location);
    }
  }

  private static byte[] concat(byte[] first, byte[] second) {
    byte[] out = Arrays.copyOf(first, first.length + second.length);
    System.arraycopy(second, 0, out, first.length, second.length);
    return out;
  }
}
