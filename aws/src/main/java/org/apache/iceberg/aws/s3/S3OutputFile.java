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
package org.apache.iceberg.aws.s3;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.iceberg.encryption.NativeFileCryptoParameters;
import org.apache.iceberg.encryption.NativelyEncryptedFile;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CAS;
import org.apache.iceberg.io.FileChecksumOutputStream;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.io.ByteStreams;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.InvalidWriteOffsetException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.TooManyPartsException;

public class S3OutputFile extends BaseS3File implements AtomicOutputFile, NativelyEncryptedFile {
  // Client errors the SDK's retry policy retries as transient (its retryable error codes, less
  // InternalError, a 500): no refusal, though nothing landed on the attempt that got one
  private static final Set<String> TRANSIENT_CODES =
      ImmutableSet.of("RequestTimeout", "RequestTimeoutException", "PriorRequestNotComplete");

  private NativeFileCryptoParameters nativeEncryptionParameters;
  // Atomic-write precondition: when non-null, ifMatch=etag pins the live object; when null and
  // assertAbsent=true, a CAS sends ifNoneMatch=* (the destination must not exist) and an append
  // looks up the object it extends; when both are unset (vanilla overwrite path), no precondition
  // is applied.
  private final String etag;
  private final boolean assertAbsent;
  // The pinned object's length, if known: an append extends the object the etag pins, so it
  // writes at that length, which needs no lookup
  private final Long length;

  static S3OutputFile fromLocation(
      String location, PrefixedS3Client client, MetricsContext metrics) {
    return fromLocation(location, client, metrics, null, false);
  }

  static S3OutputFile fromLocation(
      String location, PrefixedS3Client client, MetricsContext metrics, String etag) {
    return fromLocation(location, client, metrics, etag, false);
  }

  static S3OutputFile fromLocation(
      String location,
      PrefixedS3Client client,
      MetricsContext metrics,
      String etag,
      boolean assertAbsent) {
    return fromLocation(location, client, metrics, etag, assertAbsent, null);
  }

  static S3OutputFile fromLocation(
      String location,
      PrefixedS3Client client,
      MetricsContext metrics,
      String etag,
      boolean assertAbsent,
      Long length) {
    return new S3OutputFile(
        client.s3(),
        client.s3FileIOProperties().isS3AnalyticsAcceleratorEnabled() ? client.s3Async() : null,
        new S3URI(location, client.s3FileIOProperties().bucketToAccessPointMapping()),
        client.s3FileIOProperties(),
        metrics,
        etag,
        assertAbsent,
        length);
  }

  S3OutputFile(
      S3Client client,
      S3AsyncClient asyncClient,
      S3URI uri,
      S3FileIOProperties s3FileIOProperties,
      MetricsContext metrics,
      String etag) {
    this(client, asyncClient, uri, s3FileIOProperties, metrics, etag, false);
  }

  S3OutputFile(
      S3Client client,
      S3AsyncClient asyncClient,
      S3URI uri,
      S3FileIOProperties s3FileIOProperties,
      MetricsContext metrics,
      String etag,
      boolean assertAbsent) {
    this(client, asyncClient, uri, s3FileIOProperties, metrics, etag, assertAbsent, null);
  }

  S3OutputFile(
      S3Client client,
      S3AsyncClient asyncClient,
      S3URI uri,
      S3FileIOProperties s3FileIOProperties,
      MetricsContext metrics,
      String etag,
      boolean assertAbsent,
      Long length) {
    super(client, asyncClient, uri, s3FileIOProperties, metrics);
    this.etag = etag;
    this.assertAbsent = assertAbsent;
    this.length = length;
  }

  /**
   * Create an output stream for the specified location if the target object does not exist in S3 at
   * the time of invocation.
   *
   * @return output stream
   */
  @Override
  public PositionOutputStream create() {
    if (!exists()) {
      return createOrOverwrite();
    } else {
      throw new AlreadyExistsException("Location already exists: %s", uri());
    }
  }

  @Override
  public PositionOutputStream createOrOverwrite() {
    try {
      return new S3OutputStream(client(), uri(), s3FileIOProperties(), metrics());
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create output stream for location: " + uri(), e);
    }
  }

  @Override
  public InputFile toInputFile() {
    return new S3InputFile(
        client(), asyncClient(), uri(), null, s3FileIOProperties(), metrics(), etag);
  }

  @Override
  public NativeFileCryptoParameters nativeCryptoParameters() {
    return nativeEncryptionParameters;
  }

  @Override
  public void setNativeCryptoParameters(NativeFileCryptoParameters nativeCryptoParameters) {
    this.nativeEncryptionParameters = nativeCryptoParameters;
  }

  @Override
  public CAS prepare(Supplier<InputStream> source, Strategy howto) throws IOException {
    // S3OutputStream forces multipart upload w/ attendant MD5 and work pool... meh, do it manually
    // in writeAtomic. Catalog + metadata writes are likely smaller than multipart would justify.
    final S3Checksum checksum = new S3Checksum(howto);
    try (InputStream in = source.get();
        FileChecksumOutputStream chk =
            new FileChecksumOutputStream(ByteStreams.nullOutputStream(), checksum)) {
      ByteStreams.copy(in, chk);
    }
    return checksum;
  }

  @Override
  public InputFile writeAtomic(CAS token, Supplier<InputStream> source) throws IOException {
    final S3Checksum tok = (S3Checksum) token;
    switch (tok.getStrategy()) {
      case CAS:
        return replaceDestObj(tok, source, false);
      case CREATE:
        return replaceDestObj(tok, source, true);
      case APPEND:
        return appendDestObj(tok, source);
      default:
        throw new UnsupportedOperationException("Unrecognized strategy: " + tok.getStrategy());
    }
  }

  /**
   * One PUT, conditioned on the version the snapshot has seen; a {@code create} (a CREATE) on the
   * object's absence, whatever the snapshot has seen. An object S3 keeps takes an append (in a
   * directory bucket) however it was written, so a CREATE is a CAS that asserts absence.
   */
  private S3InputFile replaceDestObj(S3Checksum token, Supplier<InputStream> source, boolean create)
      throws IOException {
    try (InputStream src = source.get()) {
      final S3URI location = uri();
      PutObjectRequest.Builder reqBuilder =
          PutObjectRequest.builder()
              .bucket(location.bucket())
              .key(location.key())
              .checksumCRC32C(token.contentHeaderString())
              .contentLength(token.contentLength());
      // Atomic-write precondition: a CREATE, and a CAS from a snapshot that has seen no version
      // (assertAbsent), send ifNoneMatch=*: "object must not exist." Otherwise ifMatch pins a known
      // etag. A null etag with assertAbsent=false indicates a vanilla overwrite and applies no
      // precondition.
      if (create) {
        reqBuilder.ifNoneMatch("*");
      } else if (etag != null) {
        reqBuilder.ifMatch(etag);
      } else if (assertAbsent) {
        reqBuilder.ifNoneMatch("*");
      }
      PutObjectRequest req = reqBuilder.build();
      RequestBody content = RequestBody.fromInputStream(src, token.contentLength());
      PutObjectResponse response = client().putObject(req, content);
      return new S3InputFile(
          client(),
          asyncClient(),
          location,
          token.contentLength(),
          s3FileIOProperties(),
          metrics(),
          response.eTag());
    } catch (S3Exception e) {
      if (409 == e.statusCode()
          && "ConditionalRequestConflict".equals(e.awsErrorDetails().errorCode())) {
        throw new SupportsAtomicOperations.CASException("Conflicting operation", e);
      }
      if (412 == e.statusCode() && "PreconditionFailed".equals(e.awsErrorDetails().errorCode())) {
        throw new SupportsAtomicOperations.CASException("Target modified", e);
      }
      if (throttled(e)) {
        throw throttle(e);
      }
      if (refused(e) && sentOnce(e)) {
        throw refuse(e);
      }
      throw e;
    }
  }

  private S3InputFile appendDestObj(S3Checksum token, Supplier<InputStream> source)
      throws IOException {
    // The version to extend: the snapshot's, or, if it has seen none, the object's current one.
    // The etag condition below holds only if the object is that version, whose length is known
    final String pinned;
    final long objLength;
    if (etag != null) {
      pinned = etag;
      objLength = length != null ? length : lookup().contentLength();
    } else {
      HeadObjectResponse current = currentObject();
      pinned = current.eTag();
      objLength = length != null ? length : current.contentLength();
    }
    try (InputStream src = source.get()) {
      final S3URI location = uri();
      PutObjectRequest req =
          PutObjectRequest.builder()
              .bucket(location.bucket())
              .key(location.key())
              .checksumCRC32C(token.contentHeaderString())
              .contentLength(token.contentLength())
              .ifMatch(pinned)
              .writeOffsetBytes(objLength)
              .build();
      RequestBody content = RequestBody.fromInputStream(src, token.contentLength());
      PutObjectResponse response = client().putObject(req, content);
      return new S3InputFile(
          client(),
          asyncClient(),
          location,
          objLength + token.contentLength(),
          s3FileIOProperties(),
          metrics(),
          response.eTag());
    } catch (InvalidWriteOffsetException e) {
      throw new SupportsAtomicOperations.AppendException("Wrong offset", e);
    } catch (TooManyPartsException e) {
      throw new SupportsAtomicOperations.SegmentLimitException(
          "Cannot append to " + location() + ": the object holds the most parts S3 allows", e);
    } catch (S3Exception e) {
      if (409 == e.statusCode()
          && "ConditionalRequestConflict".equals(e.awsErrorDetails().errorCode())) {
        throw new SupportsAtomicOperations.AppendException("Conflicting operation", e);
      }
      if (412 == e.statusCode() && "PreconditionFailed".equals(e.awsErrorDetails().errorCode())) {
        throw new SupportsAtomicOperations.AppendException("Target modified", e);
      }
      if (throttled(e)) {
        throw throttle(e);
      }
      if (refused(e) && sentOnce(e)) {
        throw refuse(e);
      }
      throw e;
    }
  }

  /** The object an append to a snapshot that has seen no version extends: its current version. */
  private HeadObjectResponse currentObject() {
    try {
      return lookup();
    } catch (S3Exception e) {
      if (e.statusCode() == 404) {
        throw new SupportsAtomicOperations.AppendException(
            "Cannot append to " + location() + ": no object", e);
      }
      throw e;
    }
  }

  /**
   * The lookup an append sends first, if it needs one: a throttled lookup throttles the write, and
   * a refused one refuses it, whatever attempt the SDK's retries ended on: the write was not sent.
   */
  private HeadObjectResponse lookup() {
    try {
      return getObjectMetadata();
    } catch (S3Exception e) {
      if (throttled(e)) {
        throw throttle(e);
      }
      if (refused(e)) {
        throw refuse(e);
      }
      throw e;
    }
  }

  /**
   * Whether S3 refused a request for now: it throttled it (503 SlowDown, or any status or error
   * code the SDK's retry policy treats as throttling: 429, Throttling, RequestLimitExceeded, ...),
   * or failed it with a server error it asks the caller to retry (500 InternalError, 503
   * ServiceUnavailable; 502 and 504 from the path to it). The SDK reports its last attempt, after
   * any retries of its own. Not 501 NotImplemented, which no retry changes ({@link #refused}), nor
   * any other 4xx.
   */
  static boolean throttled(S3Exception e) {
    int status = e.statusCode();
    return e.isThrottlingException()
        || status == 500
        || status == 502
        || status == 503
        || status == 504;
  }

  /**
   * Whether S3 refused a request with a client error the same request gets again: a 4xx (a
   * malformed request or a body its checksum does not match, credentials or permissions, a missing
   * length, a body too large) or 501 NotImplemented. Not 404, 408, 409, 412, 429 or 499 (the
   * exception's javadoc says why), a throttle, a clock-skew error, nor an error the SDK's retry
   * policy treats as transient ({@link #TRANSIENT_CODES}).
   */
  static boolean refused(S3Exception e) {
    int status = e.statusCode();
    if (status == 501) {
      return true;
    }
    if (status < 400
        || status >= 500
        || status == 404
        || status == 408
        || status == 409
        || status == 412
        || status == 429
        || status == 499) {
      return false;
    }
    String code = e.awsErrorDetails() != null ? e.awsErrorDetails().errorCode() : null;
    return !e.isThrottlingException()
        && !e.isClockSkewException()
        && (code == null || !TRANSIENT_CODES.contains(code));
  }

  /**
   * Whether the SDK sent the request once. A write the SDK's retries sent again (after a 5xx, a
   * throttle, a timeout or a lost connection) may have landed on an earlier attempt, whatever the
   * last one answered; an exception that does not say how many attempts it ended (none that came
   * through the SDK's retries) proves nothing either.
   */
  static boolean sentOnce(S3Exception e) {
    Integer attempts = e.numAttempts();
    return attempts != null && attempts == 1;
  }

  /** A conditional write, or the lookup before it, that S3 refused: nothing was written. */
  private static SupportsAtomicOperations.StorageRefusedException refuse(S3Exception e) {
    String code = e.awsErrorDetails() != null ? e.awsErrorDetails().errorCode() : null;
    return new SupportsAtomicOperations.StorageRefusedException(
        "Storage refused the write (HTTP "
            + e.statusCode()
            + (code != null ? " " + code : "")
            + ")",
        e);
  }

  /**
   * A conditional write, or the lookup before it, that S3 throttled. The write may have landed: a
   * 5xx can follow a write S3 applied.
   */
  private static SupportsAtomicOperations.StorageThrottleException throttle(S3Exception e) {
    String code = e.awsErrorDetails() != null ? e.awsErrorDetails().errorCode() : null;
    return new SupportsAtomicOperations.StorageThrottleException(
        "Storage applied backpressure (HTTP "
            + e.statusCode()
            + (code != null ? " " + code : "")
            + ")",
        e);
  }
}
