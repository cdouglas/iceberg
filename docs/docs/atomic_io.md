# Atomic FileIO Operations

This document describes the `SupportsAtomicOperations` interface and its implementations in the GCS, S3, and Azure FileIO providers.

## Overview

Cloud object stores provide conditional write primitives that enable atomic updates:
- **GCS**: Generation numbers and `if-generation-match` preconditions
- **S3**: ETags and `if-match` preconditions (with S3 Express One Zone write offset)
- **Azure ADLS**: ETags and `If-Match` request conditions

The `SupportsAtomicOperations` interface exposes these primitives through a unified API, enabling catalog implementations to perform atomic multi-table transactions without external coordination services.

## Core Interfaces

### SupportsAtomicOperations

```java
public interface SupportsAtomicOperations extends FileIO {
    /**
     * Create an atomic output file that can conditionally replace an existing file.
     */
    AtomicOutputFile newOutputFile(InputFile toReplace);

    /**
     * Whether this FileIO exposes the APPEND strategy. Backends without an append primitive
     * (e.g. GCS objects are immutable) return false; callers that mix CAS and APPEND must fall
     * back to CAS-only on those backends. Of the fork's implementations only GCSFileIO returns
     * false; see Limitations for standard S3 buckets.
     */
    default boolean supportsAppend() { return true; }

    /**
     * The most bytes one APPEND to the object at location may write, or 0 if the store sets no
     * limit an append could reach. A larger append fails without landing (Azure caps an
     * AppendBlock: 4 MiB before service version 2022-11-02, 100 MiB since); a CAS is not bound
     * by it. Only ADLSFileIO sets one.
     */
    default long maxAppendBytes(String location) { return 0; }

    /** Base class for atomic-operation failures. */
    class AtomicOperationException extends RuntimeException { ... }

    /** Atomic CAS write could not complete. Subclassed below. */
    class CASException extends AtomicOperationException { ... }

    /**
     * Storage rejected the write because its CAS precondition failed (etag/generation mismatch,
     * or a "must not exist" lost a create race). Retrying the same write will fail again — the
     * caller must re-read state and reconcile before another attempt.
     *
     * This is no proof that the write did not land: an SDK retry of a write whose reply was
     * lost fails its precondition on the version the first attempt wrote. A read that does not
     * show the write rules it out.
     */
    class StorageInvariantException extends CASException { ... }

    /**
     * Storage applied backpressure (HTTP 429, 5xx, GCS per-object update rate). The caller may
     * retry the same write after a backoff: its precondition still guards it.
     *
     * The write may have landed nonetheless (a 5xx can follow an applied write; an SDK that
     * retries reports only its last attempt). A retry of a write that landed fails its
     * precondition; a caller that stops retrying must read the target to learn the outcome.
     */
    class StorageThrottleException extends CASException { ... }

    /** APPEND failed: the target changed since the snapshot (etag, or length / write offset). */
    class AppendException extends AtomicOperationException { ... }

    /**
     * APPEND refused: the object holds as many writes as the store allows (S3 Express: 10,000
     * parts; an Azure Append Blob: 50,000 blocks). Nothing landed, and no append to the object
     * can succeed; the caller must replace it (CAS) to append again.
     */
    class SegmentLimitException extends AtomicOperationException { ... }

    /**
     * Storage refused the write, or the lookup an APPEND sends first, with a client error the same
     * request gets again (400, 401, 403, 405, 411, 413, ...; 501): nothing was written, and a
     * resend cannot help until whatever the error names is fixed. Only where the error proves it:
     * not 404, 408, 409, 412, 429 or 499, not an error the SDK treats as transient, and not a
     * client error that ends an SDK's retries of the write (an earlier attempt may have landed).
     */
    class StorageRefusedException extends AtomicOperationException { ... }
}
```

### AtomicOutputFile

```java
public interface AtomicOutputFile extends OutputFile {
    enum Strategy { CAS, APPEND }

    /**
     * Prepare a checksum/token for atomic write.
     * This reads the source to compute checksums without writing.
     */
    CAS prepare(Supplier<InputStream> source, Strategy strategy) throws IOException;

    /**
     * Atomically write content, failing if the target changed since prepare().
     *
     * @param token Checksum from prepare()
     * @param source Content to write
     * @return InputFile representing the written object
     * @throws CASException if target was modified (CAS strategy)
     * @throws AppendException if offset mismatch (APPEND strategy)
     */
    InputFile writeAtomic(CAS token, Supplier<InputStream> source) throws IOException;
}
```

### Write Strategies

- **CAS (Compare-and-Swap)**: Replace the entire file atomically. Fails if the file is not the version the snapshot has seen (below).
- **APPEND**: Append to an existing file at the snapshot's length. Fails if the file is not the version the snapshot has seen, even one of the same length that a CAS wrote since (useful for log-structured formats, whose readers read only what was appended after an offset they already read), or with `SegmentLimitException` once the object holds as many writes as its store allows.

### Snapshots

The `InputFile` passed to `newOutputFile(InputFile replace)` is the snapshot a write is conditioned on, and what it has seen decides the condition, without a request of its own:

- A snapshot has **seen a version** if a write returned it (`writeAtomic`'s result), or if a lookup through it found one (`getLength()`, `exists()`; on ADLS, a read too). A CAS from it replaces only that version, and an APPEND extends only that version, at its length.
- A snapshot that has **seen no version** (a fresh `newInputFile(path)`) assumes the object does not exist, as `OutputFile.create()` does: a CAS from it creates the object only if none exists (S3 `If-None-Match: *`, GCS generation 0, ADLS a rename with `If-None-Match: *`), and fails on an existing one. An APPEND from it looks the object up when it writes, since an append extends an existing object.

So a caller that replaces an object it has not written looks it up first. A writer creating a file, which is how Iceberg writes files, pays no lookup; and a writer chaining writes (each write's result the snapshot for the next) sends one request per write.

## GCS Implementation

### GCSFileIO

Implements `SupportsAtomicOperations` using GCS generation numbers. Every CAS write is a single request: `storage.create` on standard buckets, an XML API PUT on zonal (Rapid Storage) buckets, which reject the JSON API's single-request and resumable uploads. `supportsAppend()` returns `false` — GCS objects are immutable, so APPEND has no honest implementation and the catalog format coerces its commit policy to CAS-only on this backend.

```java
public class GCSFileIO implements DelegateFileIO, SupportsAtomicOperations {
    @Override
    public AtomicOutputFile newOutputFile(InputFile replace) {
        GCSInputFile gcsInputFile = (GCSInputFile) replace;
        PrefixedStorage storage = clientForStoragePath(replace.location());
        BlobId pinnedId = gcsInputFile.pinnedBlobId();
        boolean zonal = storage.isZonalBucket(gcsInputFile.blobId().getBucket());
        return GCSOutputFile.replacing(
            gcsInputFile.blobId(), pinnedId, storage.storage(), storage.gcsFileSystem(),
            storage.gcpProperties(), metrics,
            zonal ? storage.xmlPutWriter() : null,  // CAS: one XML API PUT
            zonal ? storage::grpcStorage : null);   // regular writes: appendable upload
    }

    @Override
    public boolean supportsAppend() {
        return false;
    }
}
```

### GCSOutputFile

`prepare()` rejects `Strategy.APPEND` outright and checksums the source (CRC32C). `writeAtomic()` buffers the payload, checks it against the prepared checksum, and sends it in one request:

```java
class GCSOutputFile extends BaseGCSFile implements AtomicOutputFile {
    @Override
    public InputFile writeAtomic(CAS token, Supplier<InputStream> source) throws IOException {
        byte[] payload = ByteStreams.toByteArray(source.get());
        // The SDK computes its own CRC32C over what it sends, so a source that changed since
        // prepare() is caught here, before anything is written.
        checkMatches(token, payload);
        if (zonalWriter != null) {
            // Zonal/Rapid: one XML API PUT with x-goog-if-generation-match and
            // x-goog-hash: crc32c=... See atomic_io_gcs_rapid.md.
            return zonalWriter.writeAtomic(
                blobId(), pinnedSnapshot, token.contentHeaderString(), payload,
                gcsFileSystem(), metrics());
        }
        // Standard buckets: one multipart objects.insert with ifGenerationMatch; the response
        // carries the new generation.
        return createAtomic(payload);
    }
}
```

### GCS Preconditions

- **Standard buckets, CAS**: `storage.create(..., BlobTargetOption.generationMatch(g))` — fails with 412 if the generation changed; `generationMatch(0)`, from a snapshot that has seen no generation, requires that the object not exist
- **Rapid/zonal buckets, CAS**: XML API PUT with `x-goog-if-generation-match: g` — 412 on a stale generation, 400 on a CRC32C mismatch (see [atomic_io_gcs_rapid.md](atomic_io_gcs_rapid.md))
- **Throttling**: GCS limits mutations of a single object to about one per second (burst a few). Both bucket types return 429 past that; it maps to `StorageThrottleException`. A GCS catalog object therefore commits at most a few times per second whichever write path is used.
- **APPEND**: Rejected at `prepare()` with `IllegalArgumentException`. GCS objects are immutable.

### Regular writes on Rapid/zonal buckets

`createOrOverwrite()` (manifests, data files, metadata JSON) streams through `GCSOutputStream`, a JSON resumable upload, which zonal buckets reject; so do the XML API's resumable upload and the single-request create. On zonal buckets `GCSOutputFile` streams through `GCSZonalOutputStream` (experimental) instead: an appendable upload (gRPC `BidiWriteObject`, the only streaming write zonal buckets accept) to the final name, finalized on close. `close()` checks that the finalized object holds every byte written. The channel's `write()` is non-blocking and returns 0 when its outbound queue is full; the stream then waits for GCS to acknowledge what is queued (`flush()`) rather than spinning.

The object is visible, unfinalized, while it is written, and a writer that fails part way leaves the bytes it flushed. Iceberg reads only files a successful commit references, under names unique to each attempt, so such a file is an orphan, as a failed write leaves on other stores; it is not staged and moved, which would cost a request per file. `PrefixedStorage` builds the gRPC client on the first zonal write, from the same configuration as the HTTP client (or, for a caller-provided client, its credentials and project).

## S3 Implementation

### S3FileIO

Implements `SupportsAtomicOperations` using S3 ETags and conditional requests.

```java
public class S3FileIO implements CredentialSupplier, DelegateFileIO,
        SupportsAtomicOperations, SupportsRecoveryOperations {
    @Override
    public AtomicOutputFile newOutputFile(InputFile replace) {
        String path = replace.location();
        if (replace instanceof S3InputFile) {
            // The version the snapshot has seen, taken without a request. One that has seen
            // none assumes the object is absent: a CAS from it writes with ifNoneMatch=*, so a
            // stale "doesn't exist" writer cannot silently overwrite the winner of a create race.
            // An append writes at the snapshot's length, conditioned on its etag.
            S3InputFile snapshot = (S3InputFile) replace;
            String etag = snapshot.seenEtag();
            return S3OutputFile.fromLocation(
                path, clientForStoragePath(path), metrics, etag, etag == null,
                snapshot.knownLength());
        }
        return S3OutputFile.fromLocation(path, clientForStoragePath(path), metrics);
    }
}
```

### S3OutputFile

Uses `if-match` and `writeOffsetBytes` for atomic operations:

```java
public class S3OutputFile extends BaseS3File implements AtomicOutputFile {
    @Override
    public CAS prepare(Supplier<InputStream> source, Strategy howto) throws IOException {
        S3Checksum checksum = new S3Checksum(howto);
        try (InputStream in = source.get();
             FileChecksumOutputStream chk = new FileChecksumOutputStream(
                 NullOutputStream.INSTANCE, checksum)) {
            ByteStreams.copy(in, chk);
        }
        return checksum;
    }

    @Override
    public InputFile writeAtomic(CAS token, Supplier<InputStream> source) throws IOException {
        S3Checksum tok = (S3Checksum) token;
        switch (tok.getStrategy()) {
            case CAS:
                return replaceDestObj(tok, source);  // Uses if-match ETag
            case APPEND:
                return appendDestObj(tok, source);   // Uses writeOffsetBytes
            default:
                throw new UnsupportedOperationException();
        }
    }
}
```

### S3 Preconditions

- **CAS**: `PutObjectRequest.ifMatch(etag)`, or `ifNoneMatch("*")` from a snapshot that has seen no version - fails with 412 PreconditionFailed or 409 ConditionalRequestConflict
- **APPEND**: `PutObjectRequest.ifMatch(etag)` and `writeOffsetBytes(length)`, the snapshot's ETag and length, with no HEAD first - fails with 412 or InvalidWriteOffsetException (S3 Express One Zone only)

### S3 Checksums

S3 uses CRC32C checksums in the `x-amz-checksum-crc32c` header:

```java
class S3Checksum implements CAS, FileChecksum {
    private final CRC32C crc32c = new CRC32C();

    public String contentHeaderString() {
        byte[] bytes = ByteBuffer.allocate(4)
            .order(ByteOrder.BIG_ENDIAN)
            .putInt((int) crc32c.getValue())
            .array();
        return Base64.getEncoder().encodeToString(bytes);
    }
}
```

## Azure ADLS Implementation

Atomic writes keep the target as one of two blob types (`adls.atomic.blob-type`):

- `append-blob`: an **Append Blob**, written through the Blob API, appended with one `AppendBlock` and replaced with a Data Lake **rename**, which is atomic only on a hierarchical-namespace (ADLS Gen2) account.
- `block-blob`: a **Block Blob** that one conditional Put Blob replaces, on any account. Nothing appends: `supportsAppend(location)` is false, and an APPEND fails in `prepare`, unsent.
- `auto` (the default): `block-blob` on an account without a hierarchical namespace, where the rename fails, else `append-blob`; asked once an account (Get Account Information's `x-ms-is-hns-enabled` header).

A CREATE is one Put Blob of a Block Blob in either mode.

### ADLSFileIO

```java
public class ADLSFileIO implements DelegateFileIO, SupportsAtomicOperations {
    @Override
    public AtomicOutputFile newOutputFile(InputFile replace) {
        String path = replace.location();
        if (replace instanceof ADLSInputFile) {
            // The version the snapshot has seen, taken without a request: If-Match its ETag,
            // at its length; or, if it has seen none, If-None-Match: * (an append looks the
            // file up when it writes).
            ADLSInputFile snapshot = (ADLSInputFile) replace;
            DataLakeRequestConditions conditions = snapshot.conditions();
            if (conditions == null) {
                return outputFile(path, -1L, new DataLakeRequestConditions().setIfNoneMatch("*"), true);
            }
            return outputFile(path, replace.getLength(), conditions, false);
        }
        return outputFile(path, 0, null, false);
    }

    // Each output file builds the CAS temp's client (with the SAS the rename needs) and asks
    // whether the location keeps Block Blobs (adls.atomic.blob-type) when a write is prepared.
}
```

### ADLSOutputFile

| Strategy | Requests | Precondition | Loser sees |
|---|---|---|---|
| APPEND (append-blob) | `AppendBlock` (1) | `x-ms-blob-condition-appendpos` = snapshot length, `If-Match` = snapshot ETag, `Content-MD5` of the block | 412 `ConditionNotMet` / `AppendPositionConditionNotMet` → `AppendException` |
| CAS (append-blob) | create temp Append Blob, `AppendBlock` (one per ≤100 MiB), rename onto the target (3) | rename destination `If-Match` = snapshot ETag, or `If-None-Match: *` to create; source `If-Match` = temp ETag | 412 `ConditionNotMet` or 409 `PathAlreadyExists` → `CASException` |
| CAS (block-blob) | Put Blob of a Block Blob (1) | `If-Match` = snapshot ETag, or `If-None-Match: *` to create; `Content-MD5` | 412 `ConditionNotMet` or 409 `BlobAlreadyExists` → `CASException`; 409 `InvalidBlobType` (the target is an Append Blob) on the only attempt → `StorageRefusedException` |
| CREATE | Put Blob of a Block Blob (1) | `If-None-Match: *`; `Content-MD5` | 409 `BlobAlreadyExists` or 412 → `CASException` |

- **APPEND** is a single conditional request: the service checks both conditions and applies the block in one step, so of N writers appending to the same snapshot exactly one commits, and the committed bytes are its own. No lease.
- **CAS by Put Blob** (block-blob) replaces the blob whole or not at all, in one request billed as a write: of N writers replacing one version exactly one commits, readers see the old blob or the new one, and a GET streaming the old version while a Put Blob lands ends with the old version's bytes (`AzureBlockBlobProbe`, on flat and hierarchical Standard accounts and a Premium one, 2026-12-10).
- **CAS by rename** (append-blob) never touches the target until the rename, which is atomic on an HNS account. A writer that fails earlier leaves the target as it was (the temp is deleted in a `finally`); readers see the old file or the new one. The temp is a hidden sibling of the target (`.<name>.cas-<uuid>.tmp`), so the rename stays within one directory. Before the rename, the staged content's MD5 is checked against the prepared token, so a source that changed since `prepare()` is never published.
- The rename keeps the temp's ETag and returns it, so the returned `InputFile` pins the new ETag without a HEAD (which could observe a later writer).
- Append Blob writes go through a Blob API client built on the Data Lake client's own HTTP pipeline (credentials, policies, retries), at the blob endpoint.

Measured on a real account (2026-10-14, p50): APPEND 15 ms; CAS of 64 KiB 144 ms. Mixed races (4 appenders and 4 CAS writers on one snapshot, 10 rounds) and 12 rounds of 8 racing appenders had exactly one winner each time, with the winner's bytes stored.

### Why not the Data Lake API

The previous implementation used Data Lake writes. Both of its paths had problems the Blob API avoids:

- **CAS** with `DataLakeFileClient.uploadWithResponse` is three requests in every SDK version: `PUT ?resource=file` (conditional, and it truncates the file to 0 bytes), then append and flush, unconditioned. A writer that died after the first request left an empty file, and readers could see the file empty mid-CAS (both observed on a real account). `SupportsAtomicOperationsContractTest.casReplaceThatFailsMidWriteLeavesTargetIntact` reproduces it.
- **APPEND** with `appendWithResponse` + `flushWithResponse`: concurrent same-position appends replace each other's uncommitted bytes, independently of which flush wins the ETag race, so a successful flush did not prove *your* bytes committed. A blob lease held across the pair closed that gap at the cost of a lease (and a failed lease-acquiring append can still leave a lease behind).
- The two APIs do not mix on one file: a file written through the Data Lake API cannot be appended with `AppendBlock` (409 `InvalidBlobType`), and one written through the Blob API cannot be appended through the Data Lake API (409 `InvalidAppendOperation`). A CAS replaces such a file with an Append Blob.

### Limitations

- **SAS on the rename**: under SAS auth the rename must carry the SAS in `x-ms-rename-source`, which the service authorizes separately from the request. The SDK adds it for clients built with a SAS token (`adls.sas-token.*`); `VendedAzureSasCredentialPolicy` adds the vended token (without it, the rename fails with 403 `AuthorizationPermissionMismatch` whatever the token's permissions). Shared key and OAuth need nothing.
- **50,000 appends per file**: an Append Blob holds at most 50,000 blocks; the next `AppendBlock` fails with 409 `BlockCountExceedsLimit`, which `ADLSOutputFile` throws as `SegmentLimitException`. A CAS (compaction) starts a fresh blob.
- **Emulator**: Azurite has no Data Lake endpoint, so the CAS rename cannot run there; it does enforce the `AppendBlock` conditions.
- **Flat namespace**: the rename fails on an account without a hierarchical namespace (404 `RenameDestinationParentPathNotFound` where the target's parent is no directory, 409 `InvalidSourceOrDestinationResourceType` onto one Create Directory made), so `append-blob` cannot replace there; `auto` takes `block-blob`. The rest of `ADLSFileIO` works there, `abfss://` and `wasbs://` alike: Data Lake creates, reads, `listPrefix`, deletes, `deletePrefix`.
- **One blob type a file**: Azure refuses a Put Blob onto an Append Blob, and an `AppendBlock` or an Append Blob's creation onto a Block Blob, with 409 `InvalidBlobType`, with `If-Match` or without. So a file an `append-blob` CAS wrote takes no `block-blob` CAS (a refusal), and an APPEND onto a Block Blob fails with the service's error; only the rename replaces either type.

### Azure Checksums

`ADLSChecksum` computes the content MD5 in `prepare()` (computed once; `MessageDigest.digest()` resets the digest). APPEND sends it as the block's `Content-MD5`, which the service checks; CAS compares it with the staged content before the rename.

## Usage Example

```java
// Read current state. The lookup pins the version the CAS replaces; without it, the
// snapshot has seen no version and the CAS would only create the object.
SupportsAtomicOperations io = (SupportsAtomicOperations) catalog.io();
InputFile current = io.newInputFile("gs://bucket/catalog.state");
current.getLength();
byte[] content = readAll(current);

// Modify state
byte[] newContent = modifyState(content);

// Atomic write
AtomicOutputFile atomic = io.newOutputFile(current);
CAS token = atomic.prepare(
    () -> new ByteArrayInputStream(newContent),
    AtomicOutputFile.Strategy.CAS);

try {
    InputFile written = atomic.writeAtomic(
        token,
        () -> new ByteArrayInputStream(newContent));
    // Success - state updated atomically
} catch (SupportsAtomicOperations.CASException e) {
    // Conflict - retry from read
}
```

## Error Handling

| Provider | CAS Failure | Append Failure |
|----------|-------------|----------------|
| GCS | 412 Precondition Failed → `StorageInvariantException`; 429/5xx → `StorageThrottleException` | N/A (`supportsAppend() == false`) |
| S3 standard | 412 PreconditionFailed, 409 ConditionalRequestConflict → `CASException` | N/A (writeOffsetBytes rejected) |
| S3 Express One Zone | 412 PreconditionFailed, 409 ConditionalRequestConflict → `CASException` | InvalidWriteOffsetException → `AppendException`; TooManyPartsException → `SegmentLimitException` |
| Azure ADLS | 412 ConditionNotMet or 409 PathAlreadyExists (rename) → `CASException` | 412 ConditionNotMet / AppendPositionConditionNotMet → `AppendException`; 409 BlockCountExceedsLimit → `SegmentLimitException` |

`CASException` is the base type for atomic-CAS failures; callers that need to distinguish "snapshot is stale, must reconcile" from "transient, retry the same bytes" can catch `StorageInvariantException` and `StorageThrottleException` separately. `AppendException` covers the APPEND-strategy failures a caller retries as an append (another writer appended first); `SegmentLimitException` is a separate type, because only a CAS can follow it.

`StorageRefusedException` (a CAS or an APPEND alike, and neither a `CASException` nor an `AppendException`) is a client error that proves nothing was written: 400, 401, 403, 405, 411, 413 and other 4xx, and 501, but never 404 (mapped where it means something, such as an APPEND to a missing object; a rename retried after an attempt that landed finds its source gone), 408 or 499 (the request may not have arrived whole), 409 or 412 (conflicts) or 429 (a throttle). A 4xx that ends an SDK's retries of the write proves nothing: an earlier attempt may have landed before a 5xx or a lost reply, and the last attempt's error (credentials that expired between attempts) says nothing of it. So each provider maps a write's 4xx only when the SDK sent the write once:

- **S3**: when the exception's `numAttempts()` is 1; not S3's `RequestTimeout`, `RequestTimeoutException` or `PriorRequestNotComplete`, nor a clock-skew error, which the SDK retries as transient. A lookup before an APPEND is refused on any attempt: the write was not sent.
- **Azure**: `ADLSFileIO`'s clients count each attempt the SDK's retry policy sends (`ADLSAttempts`, a policy after the retry policy), and an `AppendBlock` or the rename that ends a CAS is refused only on its only attempt; a client built elsewhere counts none, and its errors propagate as they are. A CAS's staging of its temp blob, and an APPEND's lookup, are refused on any attempt: nothing reached the target.
- **GCS**: when the client library's retries attached no earlier attempt's failure to the error (they attach each one as a suppressed exception); not a 403 that is a rate limit (`rateLimitExceeded`, `userRateLimitExceeded`). The zonal buckets' XML PUT sends once. A 501 is a refusal, not a throttle.

## Limitations

1. **S3 APPEND**: Only supported on S3 Express One Zone (directory) buckets; standard buckets reject `writeOffsetBytes`. `S3FileIO.supportsAppend()` returns `true` for both, so a catalog on a standard bucket must not append: set `fileio.catalog.max.append.count=0` (CAS only) for `FileIOCatalog`. The standard-bucket contract test (`S3StandardFileIOAtomicTest`) overrides the contract test's `supportsAppend()` hook to skip the APPEND cases.
2. **GCS APPEND**: Not supported. GCS objects are immutable — every write replaces the whole object — so `GCSFileIO.supportsAppend()` returns `false` and `GCSOutputFile.prepare()` rejects `Strategy.APPEND` with `IllegalArgumentException`. Callers that mix CAS and APPEND in a commit log must fall back to CAS-only.
3. **ADLS APPEND**: One conditional `AppendBlock` per append, of at most `maxAppendBytes` (4 MiB before service version 2022-11-02, 100 MiB since; a larger append fails without landing, so a caller writes it by CAS, which stages it in blocks of that size); at most 50,000 appends per file between CAS compactions. CAS requires a hierarchical-namespace account (it renames).
4. **Writes per object**: an S3 Express object holds at most 10,000 parts and an Azure Append Blob 50,000 blocks, counting the write that creates or replaces it and each append. An append past the limit fails with `SupportsAtomicOperations.SegmentLimitException`, not an `AppendException`: nothing landed, and no append to the object can succeed, so the caller must replace it by CAS. `SupportsAtomicOperationsContractTest.appendPastTheSegmentLimitFails` checks this against the real store when run with `ATOMIC_SEGMENT_LIMIT_TEST=true`. It makes that many requests and would fail only if the store changed its behavior, so it is a canary to run on such a change, not part of a regular run.
5. **Large Files**: Atomic operations work best for small files (metadata, catalog state); large writes may exceed provider request timeouts.

## Testing

`SupportsAtomicOperationsContractTest` states this contract as tests: racing creates, replaces and appends have exactly one winner, whose bytes are stored; a CAS that fails mid-write leaves its target intact; a CAS from a snapshot that has seen no version fails on an existing object, and one from a snapshot that looked replaces what it saw; an APPEND from an unseen snapshot extends the object; an APPEND to a version that a CAS replaced with an object of the same length fails; and an append past the store's limit on writes per object fails with `SegmentLimitException`. Mock tests per store check that a create sends no lookup and that a lookup's version is the one written over (`TestS3UnseenSnapshot`, `TestS3OutputFileAppend`, `TestADLSInputFile`, `TestGcsInputFile`). A subclass per store runs the contract against real storage: `S3StandardFileIOAtomicTest`, `S3ExpressFileIOAtomicTest`, `GcsFileIOAtomicTest`, `GcsFileIOAtomicRapidTest` and `AdlsFileIOAtomicTest`. The fork's [README](../../README.md#testing-on-real-cloud-storage) lists the environment each needs.
