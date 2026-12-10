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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpPipeline;
import com.azure.core.http.HttpPipelineBuilder;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RequestRetryPolicy;
import com.azure.storage.common.policy.RetryPolicyType;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.models.DataLakeRequestConditions;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CAS;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * A CREATE is one Put Blob of a Block Blob, conditioned on the file's absence whatever version the
 * snapshot has seen, carrying the content's MD5; it stages nothing and renames nothing. So is a CAS
 * where atomic writes keep Block Blobs, conditioned on the version the snapshot has seen (or the
 * file's absence), and an APPEND there sends nothing. An object that exists fails it as a conflict,
 * throttling and transient server errors as a throttle, and a client error sent once as a refusal.
 * The Blob API's requests go through the SDK to a stub of the service, which records each and
 * answers as a test says.
 */
class TestADLSOutputFileCreate {

  private static final String LOCATION = "abfs://container@account.dfs.core.windows.net/dir/file";
  private static final String URL = "https://account.dfs.core.windows.net/container/dir/file";
  private static final byte[] BYTES = "written once".getBytes(StandardCharsets.UTF_8);

  @Test
  void aCreateIsOnePutBlobOfABlockBlob() throws IOException {
    for (boolean seen : new boolean[] {false, true}) {
      List<HttpRequest> sent = Lists.newArrayList();
      List<byte[]> bodies = Lists.newArrayList();
      DataLakeFileClient file =
          file(
              List.of(new ADLSAttempts()),
              request -> {
                sent.add(request);
                bodies.add(request.getBodyAsBinaryData().toBytes());
                return created(request);
              });

      InputFile written = create(seen ? pinned(file) : unseen(file), BYTES);

      assertThat(sent).as("requests, from a snapshot that has seen %s", seen).hasSize(1);
      HttpRequest put = sent.get(0);
      assertThat(put.getHttpMethod()).isEqualTo(HttpMethod.PUT);
      // the Blob endpoint, the blob's name encoded as the SDK encodes it (dir%2Ffile)
      assertThat(put.getUrl().getHost()).isEqualTo("account.blob.core.windows.net");
      assertThat(URLDecoder.decode(put.getUrl().getPath(), StandardCharsets.UTF_8))
          .isEqualTo("/container/dir/file");
      assertThat(put.getUrl().getQuery()).as("a Put Blob, not another operation").isNull();
      assertThat(put.getHeaders().getValue(HttpHeaderName.fromString("x-ms-blob-type")))
          .isEqualTo("BlockBlob");
      assertThat(put.getHeaders().getValue(HttpHeaderName.IF_NONE_MATCH)).isEqualTo("*");
      assertThat(put.getHeaders().getValue(HttpHeaderName.IF_MATCH)).isNull();
      assertThat(put.getHeaders().getValue(HttpHeaderName.CONTENT_MD5))
          .isEqualTo(Base64.getEncoder().encodeToString(md5(BYTES)));
      assertThat(bodies.get(0)).isEqualTo(BYTES);

      assertThat(written.getLength()).isEqualTo(BYTES.length);
      assertThat(((ADLSInputFile) written).conditions().getIfMatch()).isEqualTo("\"c1\"");
    }
  }

  /** The file exists: Put Blob answers 409 BlobAlreadyExists, or 412 to the condition. */
  @ParameterizedTest
  @CsvSource({"409, BlobAlreadyExists", "412, ConditionNotMet"})
  void aCreateWhereTheFileExistsIsAConflict(int status, String code) {
    DataLakeFileClient file = file(List.of(new ADLSAttempts()), r -> error(r, status, code));

    assertThatThrownBy(() -> create(unseen(file), BYTES))
        .isExactlyInstanceOf(SupportsAtomicOperations.CASException.class)
        .cause()
        .isInstanceOf(BlobStorageException.class);
  }

  @ParameterizedTest
  @CsvSource({
    "503, ServerBusy",
    "500, OperationTimedOut",
    "502, BadGateway",
    "504, GatewayTimeout",
    "429, TooManyRequests"
  })
  void aThrottledCreateIsAThrottle(int status, String code) {
    DataLakeFileClient file = file(List.of(new ADLSAttempts()), r -> error(r, status, code));

    assertThatThrownBy(() -> create(unseen(file), BYTES))
        .isExactlyInstanceOf(SupportsAtomicOperations.StorageThrottleException.class)
        .hasMessageContaining(status + " " + code);
  }

  @ParameterizedTest
  @CsvSource({
    "400, Md5Mismatch",
    "403, AuthorizationFailure",
    "413, RequestBodyTooLarge",
    "501, NotImplemented"
  })
  void aCreateRefusedOnItsOnlyAttemptIsRefused(int status, String code) {
    DataLakeFileClient file = file(List.of(new ADLSAttempts()), r -> error(r, status, code));

    assertThatThrownBy(() -> create(unseen(file), BYTES))
        .isExactlyInstanceOf(SupportsAtomicOperations.StorageRefusedException.class)
        .hasMessageContaining(status + " " + code);
  }

  /**
   * Through the SDK's retry policy: a 503, which the SDK retries, then a 403. The first attempt may
   * have landed, so the 403 is no refusal; nor is a 409 that is not BlobAlreadyExists, nor a 404.
   */
  @Test
  void aCreateErrorThatProvesNothingPropagates() {
    Deque<Integer> statuses = new ArrayDeque<>(List.of(503, 403));
    DataLakeFileClient retried =
        file(
            List.of(retries(), new ADLSAttempts()),
            request -> {
              int status = statuses.remove();
              return error(request, status, status == 503 ? "ServerBusy" : "AuthorizationFailure");
            });
    assertThatThrownBy(() -> create(unseen(retried), BYTES))
        .isExactlyInstanceOf(BlobStorageException.class)
        .extracting(e -> ((BlobStorageException) e).getStatusCode())
        .isEqualTo(403);

    for (String error : List.of("409 OperationNotAllowedOnDirectory", "404 ContainerNotFound")) {
      String[] parts = error.split(" ");
      DataLakeFileClient file =
          file(List.of(new ADLSAttempts()), r -> error(r, Integer.parseInt(parts[0]), parts[1]));
      assertThatThrownBy(() -> create(unseen(file), BYTES))
          .as(error)
          .isExactlyInstanceOf(BlobStorageException.class);
    }
  }

  /** A source that changed since prepare() is not sent. */
  @Test
  void aSourceThatChangedSincePrepareIsNotSent() {
    List<HttpRequest> sent = Lists.newArrayList();
    DataLakeFileClient file =
        file(
            List.of(new ADLSAttempts()),
            request -> {
              sent.add(request);
              return created(request);
            });
    AtomicOutputFile out = unseen(file);

    assertThatThrownBy(
            () -> {
              CAS token =
                  out.prepare(
                      () -> new ByteArrayInputStream(BYTES), AtomicOutputFile.Strategy.CREATE);
              out.writeAtomic(
                  token,
                  () -> new ByteArrayInputStream("written twice".getBytes(StandardCharsets.UTF_8)));
            })
        .isInstanceOf(IOException.class)
        .hasMessageContaining("changed since prepare()");
    assertThat(sent).isEmpty();
  }

  @Test
  void aBlockBlobCasIsOnePutBlobConditionedOnTheVersion() throws IOException {
    for (boolean seen : new boolean[] {false, true}) {
      List<HttpRequest> sent = Lists.newArrayList();
      List<byte[]> bodies = Lists.newArrayList();
      DataLakeFileClient file =
          file(
              List.of(new ADLSAttempts()),
              request -> {
                sent.add(request);
                bodies.add(request.getBodyAsBinaryData().toBytes());
                return created(request);
              });

      AtomicOutputFile out = seen ? pinnedBlock(file) : unseenBlock(file);
      InputFile written =
          out.writeAtomic(
              out.prepare(() -> new ByteArrayInputStream(BYTES), AtomicOutputFile.Strategy.CAS),
              () -> new ByteArrayInputStream(BYTES));

      assertThat(sent).as("requests, from a snapshot that has seen %s", seen).hasSize(1);
      HttpRequest put = sent.get(0);
      assertThat(put.getHttpMethod()).isEqualTo(HttpMethod.PUT);
      assertThat(put.getUrl().getHost()).isEqualTo("account.blob.core.windows.net");
      assertThat(put.getUrl().getQuery()).as("a Put Blob, not another operation").isNull();
      assertThat(put.getHeaders().getValue(HttpHeaderName.fromString("x-ms-blob-type")))
          .isEqualTo("BlockBlob");
      assertThat(put.getHeaders().getValue(HttpHeaderName.IF_MATCH))
          .isEqualTo(seen ? "\"e0\"" : null);
      assertThat(put.getHeaders().getValue(HttpHeaderName.IF_NONE_MATCH))
          .isEqualTo(seen ? null : "*");
      assertThat(put.getHeaders().getValue(HttpHeaderName.CONTENT_MD5))
          .isEqualTo(Base64.getEncoder().encodeToString(md5(BYTES)));
      assertThat(bodies.get(0)).isEqualTo(BYTES);
      assertThat(written.getLength()).isEqualTo(BYTES.length);
      assertThat(((ADLSInputFile) written).conditions().getIfMatch()).isEqualTo("\"c1\"");
    }
  }

  /** Another version, or a file where the snapshot saw none: Put Blob answers 412 or 409. */
  @ParameterizedTest
  @CsvSource({"412, ConditionNotMet", "409, BlobAlreadyExists"})
  void aBlockBlobCasThatLostIsAConflict(int status, String code) {
    DataLakeFileClient file = file(List.of(new ADLSAttempts()), r -> error(r, status, code));

    assertThatThrownBy(() -> cas(pinnedBlock(file), BYTES))
        .isExactlyInstanceOf(SupportsAtomicOperations.CASException.class)
        .hasMessageContaining("Target modified");
  }

  /**
   * An Append Blob (an append-blob CAS's file): Put Blob answers 409 InvalidBlobType however often
   * it is sent, so sent once it is a refusal; after an SDK retry, whose first attempt may have
   * landed, it proves nothing and propagates.
   */
  @Test
  void aBlockBlobCasOntoAnAppendBlobIsRefusedOnItsOnlyAttempt() {
    DataLakeFileClient file =
        file(List.of(new ADLSAttempts()), r -> error(r, 409, "InvalidBlobType"));
    assertThatThrownBy(() -> cas(pinnedBlock(file), BYTES))
        .isExactlyInstanceOf(SupportsAtomicOperations.StorageRefusedException.class)
        .hasMessageContaining("409 InvalidBlobType");

    Deque<Integer> statuses = new ArrayDeque<>(List.of(503, 409));
    DataLakeFileClient retried =
        file(
            List.of(retries(), new ADLSAttempts()),
            request -> {
              int status = statuses.remove();
              return error(request, status, status == 503 ? "ServerBusy" : "InvalidBlobType");
            });
    assertThatThrownBy(() -> cas(pinnedBlock(retried), BYTES))
        .isExactlyInstanceOf(BlobStorageException.class);
  }

  /** An APPEND where atomic writes keep Block Blobs is refused before anything is sent. */
  @Test
  void anAppendToABlockBlobSendsNothing() {
    List<HttpRequest> sent = Lists.newArrayList();
    DataLakeFileClient file =
        file(
            List.of(new ADLSAttempts()),
            request -> {
              sent.add(request);
              return created(request);
            });
    assertThatThrownBy(
            () ->
                pinnedBlock(file)
                    .prepare(
                        () -> new ByteArrayInputStream(BYTES), AtomicOutputFile.Strategy.APPEND))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining(AzureProperties.ADLS_ATOMIC_BLOB_TYPE);
    assertThat(sent).isEmpty();
  }

  private static InputFile cas(AtomicOutputFile out, byte[] bytes) throws IOException {
    CAS token = out.prepare(() -> new ByteArrayInputStream(bytes), AtomicOutputFile.Strategy.CAS);
    return out.writeAtomic(token, () -> new ByteArrayInputStream(bytes));
  }

  /** An output file pinned to version {@code e0} of 10 bytes, keeping Block Blobs. */
  private static ADLSOutputFile pinnedBlock(DataLakeFileClient file) {
    return new ADLSOutputFile(
        LOCATION,
        file,
        new AzureProperties(),
        10L,
        new DataLakeRequestConditions().setIfMatch("\"e0\""),
        MetricsContext.nullMetrics(),
        TestADLSOutputFileCreate::noTemp,
        false,
        () -> true);
  }

  /** An output file from a snapshot that has seen no version, keeping Block Blobs. */
  private static ADLSOutputFile unseenBlock(DataLakeFileClient file) {
    return new ADLSOutputFile(
        LOCATION,
        file,
        new AzureProperties(),
        -1L,
        new DataLakeRequestConditions().setIfNoneMatch("*"),
        MetricsContext.nullMetrics(),
        TestADLSOutputFileCreate::noTemp,
        true,
        () -> true);
  }

  private static InputFile create(AtomicOutputFile out, byte[] bytes) throws IOException {
    CAS token =
        out.prepare(() -> new ByteArrayInputStream(bytes), AtomicOutputFile.Strategy.CREATE);
    return out.writeAtomic(token, () -> new ByteArrayInputStream(bytes));
  }

  /** An output file pinned to version {@code e0} of 10 bytes; a CREATE stages nothing. */
  private static ADLSOutputFile pinned(DataLakeFileClient file) {
    return new ADLSOutputFile(
        LOCATION,
        file,
        new AzureProperties(),
        10L,
        new DataLakeRequestConditions().setIfMatch("\"e0\""),
        MetricsContext.nullMetrics(),
        TestADLSOutputFileCreate::noTemp);
  }

  /** An output file from a snapshot that has seen no version. */
  private static ADLSOutputFile unseen(DataLakeFileClient file) {
    return new ADLSOutputFile(
        LOCATION,
        file,
        new AzureProperties(),
        -1L,
        new DataLakeRequestConditions().setIfNoneMatch("*"),
        MetricsContext.nullMetrics(),
        TestADLSOutputFileCreate::noTemp,
        true);
  }

  private static DataLakeFileClient noTemp(String location) {
    throw new AssertionError("A CREATE stages no temp: " + location);
  }

  /** The storage SDK's retry policy, waiting a millisecond between attempts. */
  private static HttpPipelinePolicy retries() {
    return new RequestRetryPolicy(
        new RequestRetryOptions(
            RetryPolicyType.FIXED,
            3,
            (Duration) null,
            Duration.ofMillis(1),
            Duration.ofMillis(1),
            null));
  }

  /**
   * A Data Lake client whose Blob API requests go through {@code policies} to the stub, which
   * answers with {@code respond}.
   */
  private static DataLakeFileClient file(
      List<HttpPipelinePolicy> policies, Function<HttpRequest, HttpResponse> respond) {
    HttpPipeline pipeline =
        new HttpPipelineBuilder()
            .policies(policies.toArray(new HttpPipelinePolicy[0]))
            .httpClient(request -> Mono.fromCallable(() -> respond.apply(request)))
            .build();
    DataLakeFileClient file = mock(DataLakeFileClient.class);
    when(file.getHttpPipeline()).thenReturn(pipeline);
    when(file.getFileUrl()).thenReturn(URL);
    when(file.getFilePath()).thenReturn("dir/file");
    return file;
  }

  /** Put Blob's 201 Created, with the new blob's ETag. */
  private static HttpResponse created(HttpRequest request) {
    HttpHeaders headers =
        new HttpHeaders()
            .set(HttpHeaderName.ETAG, "\"c1\"")
            .set(HttpHeaderName.LAST_MODIFIED, "Thu, 10 Dec 2026 00:00:00 GMT")
            .set(HttpHeaderName.fromString("x-ms-request-server-encrypted"), "true");
    return new StubResponse(request, 201, headers, new byte[0]);
  }

  private static HttpResponse error(HttpRequest request, int status, String code) {
    HttpHeaders headers =
        new HttpHeaders()
            .set(HttpHeaderName.fromString("x-ms-error-code"), code)
            .set(HttpHeaderName.CONTENT_TYPE, "application/xml");
    String body =
        String.format(
            Locale.ROOT,
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>%s</Code>"
                + "<Message>no</Message></Error>",
            code);
    return new StubResponse(request, status, headers, body.getBytes(StandardCharsets.UTF_8));
  }

  private static byte[] md5(byte[] bytes) {
    try {
      return MessageDigest.getInstance("MD5").digest(bytes);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static final class StubResponse extends HttpResponse {
    private final int status;
    private final HttpHeaders headers;
    private final byte[] body;

    StubResponse(HttpRequest request, int status, HttpHeaders headers, byte[] body) {
      super(request);
      this.status = status;
      this.headers = headers;
      this.body = body;
    }

    @Override
    public int getStatusCode() {
      return status;
    }

    @Override
    public String getHeaderValue(String name) {
      return headers.getValue(HttpHeaderName.fromString(name));
    }

    @Override
    public HttpHeaders getHeaders() {
      return headers;
    }

    @Override
    public Flux<ByteBuffer> getBody() {
      return body.length == 0 ? Flux.empty() : Flux.defer(() -> Flux.just(ByteBuffer.wrap(body)));
    }

    @Override
    public Mono<byte[]> getBodyAsByteArray() {
      return Mono.just(body);
    }

    @Override
    public Mono<String> getBodyAsString() {
      return Mono.just(new String(body, StandardCharsets.UTF_8));
    }

    @Override
    public Mono<String> getBodyAsString(Charset charset) {
      return Mono.just(new String(body, charset));
    }
  }
}
