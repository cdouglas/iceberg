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
package org.apache.iceberg.gcp.gcs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.NoCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.CAS;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;

/**
 * A CREATE requires the object's absence (generation 0), whatever generation the file it replaces
 * has seen, on standard buckets' JSON API and zonal buckets' XML PUT alike; an object that exists
 * fails it as a CAS conflict. Writes go through the client library to a stub of the service, which
 * fails each precondition.
 */
class TestGCSOutputFileCreate {

  private static final BlobId TARGET = BlobId.of("bucket", "dir/file");
  private static final BlobId PINNED = BlobId.of("bucket", "dir/file", 5L);
  private static final byte[] BYTES = "written".getBytes(StandardCharsets.UTF_8);

  @Test
  void aCreateRequiresAbsenceWhateverTheSnapshotSaw() {
    StubTransport http = new StubTransport();
    Storage storage = storage(http);

    assertThatThrownBy(() -> create(output(storage, null)))
        .isInstanceOf(SupportsAtomicOperations.CASException.class);
    assertThat(http.urls).hasSize(1);
    assertThat(http.urls.get(0)).contains("ifGenerationMatch=0").doesNotContain("=5");

    assertThatThrownBy(
            () -> create(output(storage, new GCSXmlPutWriter(storage, new GCPProperties()))))
        .isInstanceOf(SupportsAtomicOperations.CASException.class);
    assertThat(http.generations).containsExactly("0");
  }

  /** GCS has no append: a CREATE is taken, an APPEND refused before anything is sent. */
  @Test
  void anAppendIsRefusedAndACreateTaken() {
    GCSOutputFile out = output(storage(new StubTransport()), null);
    assertThatThrownBy(
            () ->
                out.prepare(
                    () -> new ByteArrayInputStream(BYTES), AtomicOutputFile.Strategy.APPEND))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static GCSOutputFile output(Storage storage, GCSXmlPutWriter zonal) {
    return GCSOutputFile.replacing(
        TARGET,
        PINNED,
        storage,
        null,
        new GCPProperties(),
        MetricsContext.nullMetrics(),
        zonal,
        null);
  }

  private static void create(AtomicOutputFile out) throws Exception {
    CAS token =
        out.prepare(() -> new ByteArrayInputStream(BYTES), AtomicOutputFile.Strategy.CREATE);
    out.writeAtomic(token, () -> new ByteArrayInputStream(BYTES));
  }

  /** A client of the stub, sending each request once. */
  private static Storage storage(StubTransport http) {
    return StorageOptions.newBuilder()
        .setProjectId("project")
        .setCredentials(NoCredentials.getInstance())
        .setHost("http://localhost:9")
        .setTransportOptions(
            HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> http).build())
        .setRetrySettings(
            RetrySettings.newBuilder()
                .setMaxAttempts(1)
                .setTotalTimeoutDuration(Duration.ofSeconds(30))
                .build())
        .build()
        .getService();
  }

  /**
   * An HTTP transport that fails every precondition (412), recording each request's URL and its XML
   * API generation precondition.
   */
  private static final class StubTransport extends MockHttpTransport {
    private final List<String> urls = Lists.newArrayList();
    private final List<String> generations = Lists.newArrayList();

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      return new MockLowLevelHttpRequest(url) {
        @Override
        public LowLevelHttpResponse execute() {
          List<String> generation = getHeaders().get("x-goog-if-generation-match");
          if (generation != null) {
            generations.addAll(generation);
          } else {
            urls.add(url);
          }
          return new MockLowLevelHttpResponse()
              .setStatusCode(412)
              .setContentType("application/json")
              .setContent(
                  "{\"error\":{\"code\":412,\"message\":\"precondition\","
                      + "\"errors\":[{\"reason\":\"conditionNotMet\",\"message\":\"no\"}]}}");
        }
      };
    }
  }
}
