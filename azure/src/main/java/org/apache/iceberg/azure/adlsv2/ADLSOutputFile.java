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

import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.rest.Response;
import com.azure.core.util.BinaryData;
import com.azure.core.util.Context;
import com.azure.storage.blob.models.AppendBlobRequestConditions;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.options.AppendBlobCreateOptions;
import com.azure.storage.blob.options.BlockBlobSimpleUploadOptions;
import com.azure.storage.blob.specialized.AppendBlobClient;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.blob.specialized.SpecializedBlobClientBuilder;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.models.DataLakeRequestConditions;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.PathProperties;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CAS;
import org.apache.iceberg.io.FileChecksumOutputStream;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.io.ByteStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Output file for ADLS Gen2. Atomic writes keep the file as one of two blob types ({@link
 * AzureProperties#ADLS_ATOMIC_BLOB_TYPE}), but for a CREATE, which nothing appends to.
 *
 * <p>As an Append Blob (append-blob, on an account with a hierarchical namespace):
 *
 * <ul>
 *   <li><b>APPEND</b> is one {@code AppendBlock} conditioned on the snapshot's length ({@code
 *       x-ms-blob-condition-appendpos}) and ETag ({@code If-Match}), carrying the block's MD5. The
 *       service checks both conditions and applies the block in one step, so of N writers appending
 *       to the same snapshot exactly one commits, and the committed bytes are its own.
 *   <li><b>CAS</b> writes the new content to a temp Append Blob next to the target, then renames it
 *       onto the target with the snapshot's ETag (or {@code If-None-Match: *}) as destination
 *       condition. Rename is atomic on a hierarchical-namespace account: readers see the old file
 *       or the new one, and a writer that fails before the rename leaves the target untouched. A
 *       rename is billed as an iterative write (about a hundred writes).
 * </ul>
 *
 * <p>As a Block Blob (block-blob, on any account; the only atomic replace on an account without a
 * hierarchical namespace, where the Data Lake rename fails):
 *
 * <ul>
 *   <li><b>CAS</b> is one Put Blob of a Block Blob, conditioned on the snapshot's ETag ({@code
 *       If-Match}), or on the file's absence ({@code If-None-Match: *}) for a snapshot that has
 *       seen no version, and carrying the content's MD5. The service replaces the blob whole or not
 *       at all, so readers see the old file or the new one, and of N writers replacing one version
 *       exactly one commits; the others fail on 412 (or 409 {@code BlobAlreadyExists}). One
 *       request, billed as a write.
 *   <li><b>APPEND</b> is not supported ({@link ADLSFileIO#supportsAppend(String)} is false): a
 *       caller replaces the file whole for every change. Its {@code prepare} fails, sending
 *       nothing.
 * </ul>
 *
 * <p><b>CREATE</b> is one Put Blob of a Block Blob in either mode, conditioned on the file's
 * absence ({@code If-None-Match: *}) whatever version the snapshot has seen, and carrying the
 * content's MD5: of N writers creating one name exactly one commits; the others fail on 409 {@code
 * BlobAlreadyExists} (or 412). Like a Data Lake create, it makes the file's parent directories.
 *
 * <p>Neither blob type replaces the other. Azure refuses a Put Blob onto an Append Blob, and an
 * {@code AppendBlock} onto a Block Blob, with 409 {@code InvalidBlobType}: a Block Blob CAS onto a
 * file an append-blob CAS wrote is refused (sent once, {@link
 * SupportsAtomicOperations.StorageRefusedException}), and an APPEND onto a Block Blob (a CREATE's,
 * a block-blob CAS's, or a file written through the Data Lake API) fails with the service's error
 * rather than {@link SupportsAtomicOperations.AppendException}, which a caller would retry forever;
 * an append-blob CAS (a rename) replaces either.
 *
 * <p>The Append Blob mode replaced the Data Lake {@code uploadWithResponse} CAS and the leased
 * append + flush. {@code uploadWithResponse} is three requests (create, which truncates the file,
 * then append and flush, only the first conditional), so a writer that died after the create left
 * an empty file, and readers could observe one mid-write. Data Lake append + flush lets concurrent
 * writers overwrite each other's uncommitted bytes, which the lease papered over.
 *
 * <p>Under SAS auth the rename has to carry the SAS in {@code x-ms-rename-source}. The SDK adds it
 * for clients built with a SAS token ({@code adls.sas-token.*}); {@link
 * VendedAzureSasCredentialPolicy} adds the vended one. Shared key and OAuth need nothing.
 */
class ADLSOutputFile extends BaseADLSFile implements AtomicOutputFile {
  private static final Logger LOG = LoggerFactory.getLogger(ADLSOutputFile.class);

  private Long length;
  private final DataLakeRequestConditions conditions;
  // The snapshot had seen no version: a CAS asserts the file's absence, and an append extends the
  // file's current version, looked up when it writes
  private final boolean appendLooksUp;
  // Builds the Data Lake client for another location in the same file system: CAS stages its
  // temp next to the target. Clients built through ADLSFileIO carry the SAS the rename needs.
  private final Function<String, DataLakeFileClient> clients;
  // Whether atomic writes keep the file as a Block Blob (a CAS is one Put Blob, and nothing
  // appends), asked when an atomic write is prepared: the FileIO may look the account up
  private final BooleanSupplier blockBlobs;

  ADLSOutputFile(
      String location,
      DataLakeFileClient fileClient,
      AzureProperties azureProperties,
      MetricsContext metrics,
      Function<String, DataLakeFileClient> clients) {
    this(location, fileClient, azureProperties, 0, null, metrics, clients);
  }

  ADLSOutputFile(
      String location,
      DataLakeFileClient fileClient,
      AzureProperties azureProperties,
      long length,
      DataLakeRequestConditions conditions,
      MetricsContext metrics,
      Function<String, DataLakeFileClient> clients) {
    this(location, fileClient, azureProperties, length, conditions, metrics, clients, false);
  }

  ADLSOutputFile(
      String location,
      DataLakeFileClient fileClient,
      AzureProperties azureProperties,
      long length,
      DataLakeRequestConditions conditions,
      MetricsContext metrics,
      Function<String, DataLakeFileClient> clients,
      boolean appendLooksUp) {
    this(
        location,
        fileClient,
        azureProperties,
        length,
        conditions,
        metrics,
        clients,
        appendLooksUp,
        () -> false);
  }

  ADLSOutputFile(
      String location,
      DataLakeFileClient fileClient,
      AzureProperties azureProperties,
      long length,
      DataLakeRequestConditions conditions,
      MetricsContext metrics,
      Function<String, DataLakeFileClient> clients,
      boolean appendLooksUp,
      BooleanSupplier blockBlobs) {
    super(location, fileClient, azureProperties, metrics);
    this.length = length;
    this.conditions = conditions;
    this.clients = clients;
    this.appendLooksUp = appendLooksUp;
    this.blockBlobs = blockBlobs;
  }

  /**
   * Create an output stream for the specified location if the target object does not exist in Azure
   * at the time of invocation.
   *
   * @return output stream
   */
  @Override
  public PositionOutputStream create() {
    if (!exists()) {
      return createOrOverwrite();
    } else {
      throw new AlreadyExistsException("Location already exists: %s", location());
    }
  }

  @Override
  public PositionOutputStream createOrOverwrite() {
    try {
      return new ADLSOutputStream(fileClient(), azureProperties(), metrics());
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to create output stream for location: " + location(), e);
    }
  }

  @Override
  public InputFile toInputFile() {
    return new ADLSInputFile(
        location(), length, fileClient(), azureProperties(), metrics(), conditions);
  }

  @Override
  public CAS prepare(Supplier<InputStream> source, Strategy howto) {
    if (howto == Strategy.APPEND && blockBlobs.getAsBoolean()) {
      throw appendUnsupported();
    }
    final ADLSChecksum checksum = new ADLSChecksum(howto);
    try (InputStream in = source.get();
        FileChecksumOutputStream chk =
            new FileChecksumOutputStream(ByteStreams.nullOutputStream(), checksum)) {
      ByteStreams.copy(in, chk);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return checksum;
  }

  @Override
  public ADLSInputFile writeAtomic(CAS checksum, Supplier<InputStream> source) throws IOException {
    ADLSChecksum token = (ADLSChecksum) checksum;
    switch (token.getStrategy()) {
      case CAS:
        if (blockBlobs.getAsBoolean()) {
          BlobRequestConditions replaced = null;
          if (conditions != null) {
            replaced =
                new BlobRequestConditions()
                    .setIfMatch(conditions.getIfMatch())
                    .setIfNoneMatch(conditions.getIfNoneMatch());
          }
          return putBlob(token, source, replaced, false);
        }
        return replaceDestObj(token, source);
      case APPEND:
        if (blockBlobs.getAsBoolean()) {
          throw appendUnsupported();
        }
        return appendDestObj(token, source);
      case CREATE:
        return putBlob(token, source, new BlobRequestConditions().setIfNoneMatch("*"), true);
      default:
        throw new UnsupportedOperationException("Unrecognized strategy: " + token.getStrategy());
    }
  }

  /**
   * One {@code AppendBlock} at the snapshot's length, conditioned on the snapshot's ETag; for a
   * snapshot that had seen no version, the file's current ETag (and length, unless it had one).
   */
  private ADLSInputFile appendDestObj(ADLSChecksum checksum, Supplier<InputStream> source)
      throws IOException {
    String pinned = conditions == null ? null : conditions.getIfMatch();
    long at = length;
    if (appendLooksUp) {
      PathProperties current = currentFile();
      pinned = current.getETag();
      at = at >= 0 ? at : current.getFileSize();
    }
    if (pinned == null || at < 0) {
      throw new SupportsAtomicOperations.AppendException(
          "Cannot append to " + location() + ": no snapshot of an existing file", null);
    }
    final long appendLen = checksum.contentLength();
    AtomicInteger attempts = new AtomicInteger();
    try (InputStream src = source.get()) {
      String etag =
          appendBlob(fileClient())
              .appendBlockWithResponse(
                  src,
                  appendLen,
                  // The service rejects the block (400 Md5Mismatch) if the bytes sent are not the
                  // ones prepare() checksummed.
                  checksum.contentChecksumBytes(),
                  new AppendBlobRequestConditions().setAppendPosition(at).setIfMatch(pinned),
                  null,
                  ADLSAttempts.counting(attempts))
              .getValue()
              .getETag();
      this.length = at + appendLen;
      return snapshot(length, etag);
    } catch (BlobStorageException e) {
      if (412 == e.getStatusCode()) {
        // ConditionNotMet (ETag) or AppendPositionConditionNotMet (length): another writer won
        throw new SupportsAtomicOperations.AppendException("Target modified", e);
      }
      if (404 == e.getStatusCode()) {
        throw new SupportsAtomicOperations.AppendException("Target no longer exists", e);
      }
      if (409 == e.getStatusCode()
          && BlobErrorCode.BLOCK_COUNT_EXCEEDS_LIMIT.equals(e.getErrorCode())) {
        // an Append Blob holds 50,000 blocks; a CAS replaces it
        throw new SupportsAtomicOperations.SegmentLimitException(
            "Cannot append to " + location() + ": the blob holds the most blocks Azure allows", e);
      }
      if (throttled(e.getStatusCode())) {
        throw throttle(e, e.getStatusCode(), e.getErrorCode());
      }
      if (refused(e.getStatusCode()) && attempts.get() == 1) {
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      // 409 InvalidBlobType (written through the Data Lake API; a CAS converts it) propagates as it
      // is: retrying the append cannot succeed.
      throw e;
    }
  }

  /**
   * One Put Blob of a Block Blob, conditioned on {@code required}, carrying the content's MD5: a
   * CREATE ({@code create}) on the file's absence whatever version the snapshot has seen, a
   * block-blob CAS on the version the snapshot has seen, or its absence (the class comment).
   */
  private ADLSInputFile putBlob(
      ADLSChecksum checksum,
      Supplier<InputStream> source,
      BlobRequestConditions required,
      boolean create)
      throws IOException {
    byte[] content;
    try (InputStream src = source.get()) {
      content = ByteStreams.toByteArray(src);
    }
    MessageDigest digest = md5();
    digest.update(content);
    if (content.length != checksum.contentLength()
        || !Arrays.equals(digest.digest(), checksum.contentChecksumBytes())) {
      throw new IOException(
          String.format(
              Locale.ROOT,
              "Source for %s changed since prepare(): %d bytes, prepared %d",
              location(),
              content.length,
              checksum.contentLength()));
    }
    AtomicInteger attempts = new AtomicInteger();
    try {
      String etag =
          blockBlob(fileClient())
              .uploadWithResponse(
                  // bytes, so that the SDK's retries send the body again
                  new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(content))
                      // The service rejects the blob (400 Md5Mismatch) if the bytes it got are not
                      // these.
                      .setContentMd5(checksum.contentChecksumBytes())
                      .setRequestConditions(required),
                  null,
                  ADLSAttempts.counting(attempts))
              .getValue()
              .getETag();
      this.length = checksum.contentLength();
      return snapshot(length, etag);
    } catch (BlobStorageException e) {
      if (412 == e.getStatusCode()
          || (409 == e.getStatusCode()
              && BlobErrorCode.BLOB_ALREADY_EXISTS.equals(e.getErrorCode()))) {
        // the file exists (a CREATE, or a CAS asserting absence) or is another version (a CAS):
        // another writer's, or this write's own on an attempt before the SDK's last
        throw new SupportsAtomicOperations.CASException(
            create ? "Location exists" : "Target modified", e);
      }
      if (throttled(e.getStatusCode())) {
        throw throttle(e, e.getStatusCode(), e.getErrorCode());
      }
      if (refused(e.getStatusCode()) && attempts.get() == 1) {
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      if (409 == e.getStatusCode()
          && BlobErrorCode.INVALID_BLOB_TYPE.equals(e.getErrorCode())
          && attempts.get() == 1) {
        // An Append Blob, which an append-blob CAS wrote: Put Blob cannot replace it, however often
        // it is sent. Nothing landed.
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      throw e;
    }
  }

  /** An APPEND, in block-blob mode, where nothing appends: refused before anything is sent. */
  private UnsupportedOperationException appendUnsupported() {
    return new UnsupportedOperationException(
        "Cannot append to "
            + location()
            + ": atomic writes keep it as a Block Blob ("
            + AzureProperties.ADLS_ATOMIC_BLOB_TYPE
            + "), which takes no appends");
  }

  /**
   * Stage the content in a temp Append Blob next to the target, then rename it onto the target with
   * the snapshot's ETag as the destination condition.
   */
  private ADLSInputFile replaceDestObj(ADLSChecksum checksum, Supplier<InputStream> source)
      throws IOException {
    Preconditions.checkState(
        clients != null, "Atomic writes need a client factory: %s", location());
    DataLakeFileClient temp = clients.apply(tempLocation());
    AppendBlobClient tempBlob = appendBlob(temp);
    boolean renamed = false;
    AtomicInteger renames = new AtomicInteger();
    try {
      String etag = stage(tempBlob, checksum, source);
      DataLakeRequestConditions destination = null;
      if (conditions != null) {
        destination =
            new DataLakeRequestConditions()
                .setIfMatch(conditions.getIfMatch())
                .setIfNoneMatch(conditions.getIfNoneMatch());
      }
      Response<DataLakeFileClient> resp =
          temp.renameWithResponse(
              null,
              fileClient().getFilePath(),
              new DataLakeRequestConditions().setIfMatch(etag),
              destination,
              null,
              ADLSAttempts.counting(renames));
      renamed = true;
      // The rename keeps the temp's ETag; the response carries it too. Never re-read it: a HEAD
      // after the rename could see a later writer's ETag.
      String renamedEtag = resp.getHeaders().getValue(HttpHeaderName.ETAG);
      this.length = checksum.contentLength();
      return snapshot(length, renamedEtag != null ? renamedEtag : etag);
    } catch (DataLakeStorageException e) {
      if (412 == e.getStatusCode()) {
        // ConditionNotMet on the destination: the target moved on
        throw new SupportsAtomicOperations.CASException("Target modified", e);
      }
      if (409 == e.getStatusCode() && "PathAlreadyExists".equals(e.getErrorCode())) {
        throw new SupportsAtomicOperations.CASException("Location exists", e);
      }
      if (throttled(e.getStatusCode())) {
        throw throttle(e, e.getStatusCode(), e.getErrorCode());
      }
      // A 404 is no refusal: a rename the SDK sent again after an attempt that landed finds its
      // source gone
      if (refused(e.getStatusCode()) && renames.get() == 1) {
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      throw e;
    } catch (BlobStorageException e) {
      // staging the temp: nothing reached the target, whatever attempt the SDK's retries ended on
      if (throttled(e.getStatusCode())) {
        throw throttle(e, e.getStatusCode(), e.getErrorCode());
      }
      if (refused(e.getStatusCode())) {
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      throw e;
    } finally {
      if (!renamed) {
        try {
          tempBlob.deleteIfExists();
        } catch (RuntimeException e) {
          LOG.warn("Failed to delete CAS temp {}", temp.getFilePath(), e);
        }
      }
    }
  }

  /**
   * Write the content to a new Append Blob, in blocks no larger than the service accepts, and check
   * that it is what {@code prepare()} checksummed. Returns the blob's ETag.
   */
  private String stage(AppendBlobClient blob, ADLSChecksum checksum, Supplier<InputStream> source)
      throws IOException {
    String etag =
        blob.createWithResponse(
                new AppendBlobCreateOptions()
                    .setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*")),
                null,
                Context.NONE)
            .getValue()
            .getETag();
    MessageDigest whole = md5();
    long written = 0;
    byte[] buf =
        new byte
            [(int) Math.max(1, Math.min(blob.getMaxAppendBlockBytes(), checksum.contentLength()))];
    try (InputStream src = source.get()) {
      int n;
      while ((n = ByteStreams.read(src, buf, 0, buf.length)) > 0) {
        whole.update(buf, 0, n);
        MessageDigest block = md5();
        block.update(buf, 0, n);
        etag =
            blob.appendBlockWithResponse(
                    new ByteArrayInputStream(buf, 0, n),
                    n,
                    block.digest(),
                    new AppendBlobRequestConditions().setAppendPosition(written).setIfMatch(etag),
                    null,
                    Context.NONE)
                .getValue()
                .getETag();
        written += n;
      }
    }
    if (written != checksum.contentLength()
        || !Arrays.equals(whole.digest(), checksum.contentChecksumBytes())) {
      throw new IOException(
          String.format(
              Locale.ROOT,
              "Source for %s changed since prepare(): %d bytes, prepared %d",
              location(),
              written,
              checksum.contentLength()));
    }
    return etag;
  }

  /** The file an append to a snapshot that had seen no version extends: its current version. */
  private PathProperties currentFile() {
    try {
      return fileClient().getProperties();
    } catch (DataLakeStorageException e) {
      if (404 == e.getStatusCode()) {
        throw new SupportsAtomicOperations.AppendException(
            "Cannot append to " + location() + ": no file", e);
      }
      if (throttled(e.getStatusCode())) {
        throw throttle(e, e.getStatusCode(), e.getErrorCode());
      }
      // a lookup: the write was not sent, whatever attempt the SDK's retries ended on
      if (refused(e.getStatusCode())) {
        throw refuse(e, e.getStatusCode(), e.getErrorCode());
      }
      throw e;
    }
  }

  /**
   * Whether Azure Storage refused a request with a client error the same request gets again: a 4xx
   * (a malformed request or a block its MD5 does not match, credentials or permissions, a missing
   * length, a block too large) or 501 NotImplemented. Not 404, 408, 409, 412, 429 or 499 (the
   * exception's javadoc says why). The SDK reports its last attempt: a write's error proves that
   * nothing landed only if it sent the write once ({@link ADLSAttempts}).
   */
  static boolean refused(int status) {
    return status == 501
        || (status >= 400
            && status < 500
            && status != 404
            && status != 408
            && status != 409
            && status != 412
            && status != 429
            && status != 499);
  }

  /** A conditional write, or a request of it, that Azure refused: nothing reached the target. */
  private static SupportsAtomicOperations.StorageRefusedException refuse(
      HttpResponseException e, int status, Object code) {
    return new SupportsAtomicOperations.StorageRefusedException(
        "Storage refused the write (HTTP " + status + (code != null ? " " + code : "") + ")", e);
  }

  /**
   * Whether Azure Storage refused a request for now: it throttled it (503 ServerBusy, the account's
   * or a partition's request, ingress or egress limit; 429), or failed it with a server error it
   * asks the caller to retry (500 InternalError and OperationTimedOut; 502 and 504 from the path to
   * it). The SDK reports its last attempt, after any retries of its own. Not 501, which no retry
   * changes ({@link #refused}), nor any 4xx but 429.
   */
  static boolean throttled(int status) {
    return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
  }

  /**
   * A conditional write, or a request of it, that Azure throttled. The write may have landed: a 5xx
   * can follow a write the service applied (an AppendBlock, a Put Blob, or the rename that ends a
   * CAS).
   */
  private static SupportsAtomicOperations.StorageThrottleException throttle(
      HttpResponseException e, int status, Object code) {
    return new SupportsAtomicOperations.StorageThrottleException(
        "Storage applied backpressure (HTTP " + status + (code != null ? " " + code : "") + ")", e);
  }

  private ADLSInputFile snapshot(long len, String etag) {
    return new ADLSInputFile(
        location(),
        len,
        fileClient(),
        azureProperties(),
        metrics(),
        new DataLakeRequestConditions().setIfMatch(etag));
  }

  // A hidden sibling of the target: same directory, so the rename stays within it.
  private String tempLocation() {
    String loc = location();
    int slash = loc.lastIndexOf('/');
    return loc.substring(0, slash + 1)
        + "."
        + loc.substring(slash + 1)
        + ".cas-"
        + UUID.randomUUID()
        + ".tmp";
  }

  /**
   * The Blob API client for a Data Lake file: same pipeline (credentials, policies, retries), blob
   * endpoint. Append Blob writes go through the Blob API; the Data Lake API has no equivalent.
   */
  static AppendBlobClient appendBlob(DataLakeFileClient file) {
    return new SpecializedBlobClientBuilder()
        .pipeline(file.getHttpPipeline())
        .endpoint(blobEndpoint(file))
        .buildAppendBlobClient();
  }

  /**
   * The Block Blob client for a Data Lake file, as {@link #appendBlob} builds the Append Blob's.
   */
  static BlockBlobClient blockBlob(DataLakeFileClient file) {
    return new SpecializedBlobClientBuilder()
        .pipeline(file.getHttpPipeline())
        .endpoint(blobEndpoint(file))
        .buildBlockBlobClient();
  }

  private static String blobEndpoint(DataLakeFileClient file) {
    return file.getFileUrl().replaceFirst("^(https?://[^/]*?)\\.dfs\\.", "$1.blob.");
  }

  private static MessageDigest md5() {
    try {
      return MessageDigest.getInstance("MD5");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("Missing MD5 implementation", e);
    }
  }
}
