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
package org.apache.iceberg.io;

/**
 * A FileIO whose writes can be conditioned on the version of the object they replace or extend.
 *
 * <p>Reads are of one version. An {@link InputFile} from this FileIO reads the version it has seen
 * (see {@link #newOutputFile(InputFile)}), and a stream from it reads that version, or, if the file
 * has seen none when the stream first reads, the one the stream's first request finds. Every later
 * read of the stream, sequential or by range ({@link RangeReadable}), and every request a reopen
 * sends, asks for that version: it returns that version's bytes or fails with {@link
 * StaleReadException}, and never returns bytes of another version. A write makes a new version, an
 * append too: a read of the version before it fails as stale on a store that reads only its live
 * version (S3, ADLS and GCS ask for it by a precondition), or returns that version's bytes on one
 * that keeps them. On a store whose reads record the version ({@link #readsRecordVersion()}: S3,
 * ADLS), a file whose first request was a read has seen the version that read found: its length is
 * that version's, and a CAS from it replaces only that version.
 *
 * <p>On such a store a stream may also seek past the end of the object: a read there returns -1,
 * the end of the stream, as one at the end does (S3 and ADLS answer a GET from an object's end or
 * past it with 416, which the stream reports as its end, not as an error). So a reader that does
 * not know the object's length reads from an offset to the end in one request.
 */
public interface SupportsAtomicOperations extends FileIO {
  /**
   * Create a new atomic output file that will replace the given input file: the version of the
   * object it saw.
   *
   * <p>A snapshot has seen a version if a write returned it, or if a lookup through it ({@code
   * getLength()}, {@code exists()}) or, on a store whose reads record it, a read found one. A CAS
   * replaces only that version. A snapshot that has seen none, such as a fresh {@link
   * #newInputFile(String)}, assumes the object does not exist, as {@link OutputFile#create()} does
   * for a new file: a CAS from it creates the object only if none exists, and sends no lookup to
   * learn that. To replace an object it has not read, a caller looks it up first. An APPEND extends
   * an existing object, so an APPEND from a snapshot that has seen no version looks the object up
   * when it writes. A {@link AtomicOutputFile.Strategy#CREATE} creates the object only if none
   * exists, whatever version the snapshot has seen, and sends no lookup either.
   *
   * <p>A version is what the store names one by: GCS's generation and ADLS's ETag are new on every
   * write, but on an S3 general-purpose bucket the ETag of an object written in one part (as a CAS
   * writes one) is a hash of its bytes. There a CAS from a version also replaces a later version
   * that holds the same bytes (A-B-A): a caller whose replaces may repeat an earlier version's
   * bytes cannot tell that the object changed in between, and must make each replace's bytes its
   * own (fileio-catalog's log draws a fresh incarnation into every replace).
   *
   * @param replace a snapshot of the object to replace
   * @return a new atomic output file
   */
  AtomicOutputFile newOutputFile(InputFile replace);

  /**
   * Whether this FileIO supports the {@link AtomicOutputFile.Strategy#APPEND} strategy on top of an
   * existing object at every location it serves. Backends that have no append primitive (e.g. GCS
   * objects are immutable -- every write replaces the whole object) return {@code false}, and so
   * does a FileIO whose stores append at some locations only (S3: directory buckets alone), which
   * answers by location in {@link #supportsAppend(String)}. A caller that writes one object asks by
   * its location. Defaults to {@code true} since most backends with conditional writes can also
   * support an offset-pinned append.
   */
  default boolean supportsAppend() {
    return true;
  }

  /**
   * Whether an {@link AtomicOutputFile.Strategy#APPEND} to the object at {@code location} can land:
   * the store that holds it has an append primitive there. Where this is false every APPEND fails,
   * so callers that mix CAS and APPEND in a commit log must commit by CAS alone. Defaults to {@link
   * #supportsAppend()}, the FileIO's answer for every location.
   */
  default boolean supportsAppend(String location) {
    return supportsAppend();
  }

  /**
   * The most bytes one {@link AtomicOutputFile.Strategy#APPEND} to the object at {@code location}
   * may write, or 0 if the store sets no limit an append could reach. A larger append fails without
   * landing (Azure caps an {@code AppendBlock}: 4 MiB before service version 2022-11-02, 100 MiB
   * since); a CAS is not bound by it. Defaults to 0.
   */
  default long maxAppendBytes(String location) {
    return 0L;
  }

  /**
   * Whether a read through a file that has seen no version records the version it found: the file
   * has then seen it, so its length takes no request, its later reads ask for that version, and a
   * CAS from it replaces only that version. S3 and ADLS do (a GET's response reports the object's
   * ETag and its length, from {@code Content-Range} for a ranged GET). So a caller that reads such
   * a file first reads one version in one request, with no lookup before it, from an offset to the
   * end too, and a read from the end or past it returns the stream's end. Where this is false (GCS:
   * its client library reports no generation a read found), a file that has seen no version reads
   * the live one at each request, and a caller that wants one version looks the file up first.
   * Defaults to {@code false}.
   */
  default boolean readsRecordVersion() {
    return false;
  }

  class AtomicOperationException extends RuntimeException {
    public AtomicOperationException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * Thrown when an atomic CAS write cannot complete. Subclasses distinguish a real precondition
   * failure (storage rejected the write because our snapshot was stale) from a transient
   * backpressure signal where retrying the same write should succeed. Callers that don't care about
   * the distinction can catch this base type.
   */
  class CASException extends AtomicOperationException {
    public CASException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * Storage rejected the write because its CAS precondition failed: the target's ETag/generation no
   * longer matches the snapshot we pinned, or "object must not exist" lost a create race. Retrying
   * the same write will fail again -- the caller must re-read state and reconcile before another
   * attempt.
   *
   * <p>This is no proof that the write did not land: when an SDK retries a write whose reply was
   * lost, the retry fails its precondition on the version the first attempt wrote. That write
   * landed before the reply, so a read that does not show it rules it out.
   */
  class StorageInvariantException extends CASException {
    public StorageInvariantException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * Storage applied backpressure, or failed the write with an error it asks callers to retry after
   * (HTTP 429 rate limit; a transient 5xx server error, such as S3's 503 SlowDown or 500
   * InternalError and Azure's 503 ServerBusy or 500 OperationTimedOut; GCS per-object update rate).
   * The caller may retry the same write after a backoff: its precondition still guards it. Thrown
   * for every {@link AtomicOutputFile.Strategy} alike (a throttled APPEND is this, not an {@link
   * AppendException}), and for a lookup the write sends before it.
   *
   * <p>The write may have landed nonetheless. A 5xx can follow a write the service applied, and an
   * SDK that retries internally reports only its last attempt, which a write that landed on an
   * earlier one does not prevent. A retry of a write that landed fails its precondition; if the
   * caller stops retrying instead, it must read the target to learn whether the write took effect.
   */
  class StorageThrottleException extends CASException {
    public StorageThrottleException(String message, Exception cause) {
      super(message, cause);
    }
  }

  class AppendException extends AtomicOperationException {
    public AppendException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * Storage refused a conditional write, or the lookup it sends first, with a client error that the
   * same request gets again: HTTP 400 (a malformed request, a checksum the body does not match),
   * 401 or 403 (credentials or permissions), 405, 411, 413 (a body larger than the store takes), or
   * 501 (a feature the store does not implement). Nothing was written, and sending the write again
   * cannot help until whatever the error names is fixed. Thrown for every {@link
   * AtomicOutputFile.Strategy} alike. Not a {@link CASException}: no condition failed, and no wait
   * helps.
   *
   * <p>Only an error that proves nothing landed is this. Not 404, which the provider maps where it
   * says something of the write (an APPEND to an object that does not exist is an {@link
   * AppendException}) and otherwise lets out as it is: a rename whose earlier attempt landed finds
   * its source gone. Not 408 or 499 (the request may not have arrived whole, and an SDK retries a
   * 408), 409 or 412 (conflicts, which are no proof either), nor 429 ({@link
   * StorageThrottleException}). Not an error the SDK treats as transient (S3's {@code
   * RequestTimeout} or a clock-skew error, GCS's rate limits). And not a client error that ends an
   * SDK's retries of the write: an earlier attempt may have landed, its reply lost or failed with a
   * 5xx, and the last attempt's 4xx (credentials that expired between attempts) says nothing of it.
   * A provider that cannot tell whether its SDK sent the write once lets the error out as it is.
   */
  class StorageRefusedException extends AtomicOperationException {
    public StorageRefusedException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * A read through an {@link InputFile} asked for the version the file or its stream reads, and the
   * store no longer serves it: a write replaced it or, on a store that makes a new version with
   * each append, extended it. The read returned no bytes of another version. A caller that wants
   * the object's current bytes reads it through a fresh {@link #newInputFile(String)}.
   */
  class StaleReadException extends AtomicOperationException {
    public StaleReadException(String message, Exception cause) {
      super(message, cause);
    }
  }

  /**
   * Storage rejected an APPEND because the object holds as many writes as the store allows: S3
   * Express caps an object at 10,000 parts, and Azure an Append Blob at 50,000 blocks. Nothing
   * landed, and no append to this object can succeed; the caller must replace the object (CAS) to
   * append again. Not an {@link AppendException}, which a caller retries as an append at the
   * object's new length.
   */
  class SegmentLimitException extends AtomicOperationException {
    public SegmentLimitException(String message, Exception cause) {
      super(message, cause);
    }
  }
}
