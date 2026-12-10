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

import com.azure.core.util.BinaryData;
import com.azure.core.util.Context;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.AppendBlobRequestConditions;
import com.azure.storage.blob.models.BlobProperties;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.models.StorageAccountInfo;
import com.azure.storage.blob.options.AppendBlobCreateOptions;
import com.azure.storage.blob.options.BlockBlobSimpleUploadOptions;
import com.azure.storage.blob.specialized.AppendBlobClient;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;
import java.io.ByteArrayInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;

/**
 * Probes of a real account's semantics for a catalog object kept as a Block Blob that every change
 * replaces whole by one conditional Put Blob (fileio-catalog errata D58 (Block Blob catalog
 * object)): Put Blob as a CAS, reads across it, what a Block Blob and an Append Blob refuse of each
 * other, the fork's ADLSFileIO and the Data Lake rename on the account, and the latency of an
 * Install and a checkpoint each way. Each probe writes JSON lines, to stdout and to {@code
 * AZURE_PROBE_OUT} if set, and deletes the blobs it wrote. Not a test: it asserts nothing; {@link
 * #main} runs the probes its argument (or {@code AZURE_PROBE}) names, comma-separated or {@code
 * all}, with {@code AZURE_STORAGE_ACCOUNT}, {@code AZURE_TEST_CONTAINER} and {@code
 * AZURE_STORAGE_SAS_TOKEN} as {@link AdlsFileIOAtomicTest} takes them, from the module's test class
 * path.
 */
public class AzureBlockBlobProbe {
  private static final String X_MS_VERSION = "2025-05-05";

  private final String account;
  private final String container;
  private final String sas;
  private final String run = UUID.randomUUID().toString().substring(0, 8);
  private final BlobContainerClient blobs;
  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
  private final PrintStream out;

  AzureBlockBlobProbe(String account, String container, String sas, PrintStream out) {
    this.account = account;
    this.container = container;
    this.sas = sas.startsWith("?") ? sas.substring(1) : sas;
    this.out = out;
    this.blobs =
        new BlobContainerClientBuilder()
            .endpoint("https://" + account + ".blob.core.windows.net")
            .containerName(container)
            .sasToken(this.sas)
            // the service's answer to each request, not the SDK's last retry's
            .retryOptions(
                new RequestRetryOptions(RetryPolicyType.FIXED, 1, (Integer) null, null, null, null))
            .buildClient();
  }

  public static void main(String[] args) throws Exception {
    String probes = args.length > 0 ? args[0] : System.getenv("AZURE_PROBE");
    run(probes);
  }

  private static void run(String probes) throws Exception {
    String account = System.getenv("AZURE_STORAGE_ACCOUNT");
    String container = System.getenv("AZURE_TEST_CONTAINER");
    String sas = System.getenv("AZURE_STORAGE_SAS_TOKEN");
    String outPath = System.getenv("AZURE_PROBE_OUT");
    try (OutputStream file = outPath != null ? new FileOutputStream(outPath, true) : null) {
      PrintStream out =
          new PrintStream(
              new OutputStream() {
                @Override
                public void write(int b) throws IOException {
                  System.out.write(b);
                  if (file != null) {
                    file.write(b);
                  }
                }
              },
              true,
              StandardCharsets.UTF_8);
      AzureBlockBlobProbe probe = new AzureBlockBlobProbe(account, container, sas, out);
      List<String> names =
          "all".equals(probes)
              ? List.of(
                  "accountInfo",
                  "putBlobCas",
                  "streamedReadAcrossReplace",
                  "typeChange",
                  "adlsFileIO",
                  "renameOnto",
                  "latency")
              : Arrays.asList(probes.split(","));
      for (String name : names) {
        try {
          AzureBlockBlobProbe.class.getDeclaredMethod(name).invoke(probe);
        } catch (java.lang.reflect.InvocationTargetException e) {
          probe.emit(name, "failed", describe(e.getCause()));
        }
      }
    }
  }

  // ─── Output ──────────────────────────────────────────────────────────────────────────────────

  private void emit(String probe, Object... kv) {
    Map<String, Object> line = new LinkedHashMap<>();
    line.put("account", account);
    line.put("probe", probe);
    for (int i = 0; i + 1 < kv.length; i += 2) {
      line.put(String.valueOf(kv[i]), kv[i + 1]);
    }
    out.println(json(line));
  }

  private static String json(Object value) {
    if (value == null) {
      return "null";
    } else if (value instanceof Number || value instanceof Boolean) {
      return value.toString();
    } else if (value instanceof Map) {
      return ((Map<?, ?>) value)
          .entrySet().stream()
              .map(e -> json(String.valueOf(e.getKey())) + ":" + json(e.getValue()))
              .collect(Collectors.joining(",", "{", "}"));
    } else if (value instanceof List) {
      return ((List<?>) value)
          .stream().map(AzureBlockBlobProbe::json).collect(Collectors.joining(",", "[", "]"));
    }
    String s = String.valueOf(value).replace("\\", "\\\\").replace("\"", "\\\"");
    s = s.replace("\n", "\\n").replace("\r", "").replaceAll("sig=[^&\"\\s]*", "sig=REDACTED");
    return "\"" + s + "\"";
  }

  /** A failure as status, error code and the first line of its message. */
  private static Map<String, Object> describe(Throwable e) {
    Map<String, Object> d = new LinkedHashMap<>();
    Throwable t = e;
    while (t != null) {
      if (t instanceof BlobStorageException) {
        BlobStorageException b = (BlobStorageException) t;
        d.put("status", b.getStatusCode());
        d.put("code", String.valueOf(b.getErrorCode()));
        return d;
      }
      if (t instanceof com.azure.storage.file.datalake.models.DataLakeStorageException) {
        com.azure.storage.file.datalake.models.DataLakeStorageException b =
            (com.azure.storage.file.datalake.models.DataLakeStorageException) t;
        d.put("status", b.getStatusCode());
        d.put("code", String.valueOf(b.getErrorCode()));
        return d;
      }
      t = t.getCause();
    }
    d.put("exception", e.getClass().getSimpleName());
    String message = String.valueOf(e.getMessage());
    d.put("message", message.split("\n", 2)[0]);
    return d;
  }

  private interface Call<T> {
    T call() throws Exception;
  }

  /** What a request returned, or how it failed. */
  private static Map<String, Object> attempt(Call<?> call) {
    Map<String, Object> d = new LinkedHashMap<>();
    try {
      Object result = call.call();
      d.put("ok", true);
      if (result != null) {
        d.put("result", String.valueOf(result));
      }
    } catch (Exception e) {
      d.put("ok", false);
      d.putAll(describe(e));
    }
    return d;
  }

  // ─── Helpers ─────────────────────────────────────────────────────────────────────────────────

  private String name(String slug) {
    return "probe-" + run + "/" + slug + "-" + UUID.randomUUID().toString().substring(0, 8);
  }

  private BlockBlobClient block(String name) {
    return blobs.getBlobClient(name).getBlockBlobClient();
  }

  private AppendBlobClient append(String name) {
    return blobs.getBlobClient(name).getAppendBlobClient();
  }

  private void delete(String name) {
    try {
      blobs.getBlobClient(name).deleteIfExists();
    } catch (RuntimeException e) {
      emit("cleanup", "blob", name, "error", describe(e));
    }
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] random(int n, long seed) {
    byte[] b = new byte[n];
    new Random(seed).nextBytes(b);
    return b;
  }

  private static byte[] concat(byte[]... parts) {
    int n = 0;
    for (byte[] p : parts) {
      n += p.length;
    }
    byte[] out = new byte[n];
    int at = 0;
    for (byte[] p : parts) {
      System.arraycopy(p, 0, out, at, p.length);
      at += p.length;
    }
    return out;
  }

  private static byte[] md5(byte[] b) {
    try {
      return MessageDigest.getInstance("MD5").digest(b);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static BlobRequestConditions ifMatch(String etag) {
    return new BlobRequestConditions().setIfMatch(etag);
  }

  private byte[] download(String name) {
    return blobs.getBlobClient(name).downloadContent().toBytes();
  }

  private String url(String name, String query) {
    return "https://"
        + account
        + ".blob.core.windows.net/"
        + container
        + "/"
        + name
        + "?"
        + sas
        + (query.isEmpty() ? "" : "&" + query);
  }

  private static double percentile(List<Double> samples, double p) {
    List<Double> sorted = new ArrayList<>(samples);
    Collections.sort(sorted);
    if (sorted.isEmpty()) {
      return Double.NaN;
    }
    int index = (int) Math.ceil(p * sorted.size()) - 1;
    return Math.round(sorted.get(Math.max(0, Math.min(index, sorted.size() - 1))) * 10) / 10.0;
  }

  private static Map<String, Object> summary(List<Double> samples) {
    Map<String, Object> d = new LinkedHashMap<>();
    d.put("n", samples.size());
    d.put("p50", percentile(samples, 0.5));
    d.put("p90", percentile(samples, 0.9));
    d.put("max", percentile(samples, 1.0));
    return d;
  }

  private static double ms(long startNanos) {
    return (System.nanoTime() - startNanos) / 1e6;
  }

  // ─── Probes ──────────────────────────────────────────────────────────────────────────────────

  /** The account's kind, SKU and whether it has a hierarchical namespace. */
  void accountInfo() {
    Map<String, Object> d =
        attempt(
            () -> {
              StorageAccountInfo info =
                  new BlobServiceClientBuilder()
                      .endpoint("https://" + account + ".blob.core.windows.net")
                      .sasToken(sas)
                      .buildClient()
                      .getAccountInfo();
              return info.getAccountKind()
                  + " "
                  + info.getSkuName()
                  + " hns="
                  + info.isHierarchicalNamespaceEnabled();
            });
    emit("accountInfo", "info", d);
  }

  /**
   * Put Blob with If-Match as a CAS of a Block Blob: a stale one fails, If-None-Match: * on an
   * existing blob fails, racing writers land one, and readers see one whole version.
   */
  void putBlobCas() throws Exception {
    String name = name("putblob-cas");
    int writers = 8;
    int readers = 4;
    ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
    try {
      BlockBlobClient blob = block(name);
      String e1 =
          blob.uploadWithResponse(
                  new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("v1")))
                      .setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*")),
                  null,
                  Context.NONE)
              .getValue()
              .getETag();
      Map<String, Object> casFresh =
          attempt(
              () ->
                  blob.uploadWithResponse(
                          new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("v2")))
                              .setRequestConditions(ifMatch(e1)),
                          null,
                          Context.NONE)
                      .getValue()
                      .getETag());
      Map<String, Object> casStale =
          attempt(
              () ->
                  blob.uploadWithResponse(
                      new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("v3")))
                          .setRequestConditions(ifMatch(e1)),
                      null,
                      Context.NONE));
      Map<String, Object> createExisting =
          attempt(
              () ->
                  blob.uploadWithResponse(
                      new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("v4")))
                          .setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*")),
                      null,
                      Context.NONE));
      emit(
          "putBlobCas",
          "casFresh",
          casFresh,
          "casStale",
          casStale,
          "createOverExisting",
          createExisting,
          "content",
          new String(download(name), StandardCharsets.UTF_8));

      // racing replaces of 8 MiB, readers polling
      List<byte[]> versions = new CopyOnWriteArrayList<>();
      versions.add(download(name));
      Map<String, Integer> total = new LinkedHashMap<>();
      AtomicBoolean done = new AtomicBoolean();
      AtomicInteger reads = new AtomicInteger();
      AtomicInteger torn = new AtomicInteger();
      List<Future<?>> readerTasks = new ArrayList<>();
      for (int r = 0; r < readers; r++) {
        readerTasks.add(
            pool.submit(
                () -> {
                  while (!done.get()) {
                    byte[] b = download(name);
                    reads.incrementAndGet();
                    boolean known = false;
                    for (byte[] v : versions) {
                      known |= Arrays.equals(v, b);
                    }
                    if (!known) {
                      // a version that landed after this read began may not be listed yet
                      Thread.sleep(200);
                      for (byte[] v : versions) {
                        known |= Arrays.equals(v, b);
                      }
                    }
                    if (!known) {
                      torn.incrementAndGet();
                    }
                  }
                  return null;
                }));
      }
      for (int round = 0; round < 6; round++) {
        String etag = blob.getProperties().getETag();
        List<byte[]> payloads = new ArrayList<>();
        for (int w = 0; w < writers; w++) {
          payloads.add(random(8 << 20, round * 100L + w));
        }
        CyclicBarrier start = new CyclicBarrier(writers);
        List<Future<Map<String, Object>>> results = new ArrayList<>();
        for (int w = 0; w < writers; w++) {
          byte[] payload = payloads.get(w);
          int writer = w;
          results.add(
              pool.submit(
                  () -> {
                    start.await();
                    Map<String, Object> o =
                        attempt(
                            () -> {
                              versions.add(payload);
                              return blob.uploadWithResponse(
                                  new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(payload))
                                      .setContentMd5(md5(payload))
                                      .setRequestConditions(ifMatch(etag)),
                                  null,
                                  Context.NONE);
                            });
                    o.put("writer", writer);
                    return o;
                  }));
        }
        int winner = -1;
        int landed = 0;
        for (Future<Map<String, Object>> f : results) {
          Map<String, Object> o = f.get();
          if (Boolean.TRUE.equals(o.get("ok"))) {
            landed += 1;
            winner = (Integer) o.get("writer");
            total.merge("landed", 1, Integer::sum);
          } else {
            total.merge(o.get("status") + " " + o.get("code"), 1, Integer::sum);
          }
        }
        boolean holds = winner >= 0 && Arrays.equals(download(name), payloads.get(winner));
        emit("putBlobCas", "round", round, "landed", landed, "blobHoldsWinner", holds);
      }
      done.set(true);
      for (Future<?> f : readerTasks) {
        f.get();
      }
      emit(
          "putBlobCas",
          "racingReplaces",
          total,
          "reads",
          reads.get(),
          "readsNotAVersion",
          torn.get());
    } finally {
      pool.shutdownNow();
      delete(name);
    }
  }

  /**
   * One GET of a 32 MiB Block Blob, streamed slowly, while a Put Blob replaces it: does the GET
   * finish with the version it began on, fail, or mix.
   */
  void streamedReadAcrossReplace() throws Exception {
    String name = name("streamed-replace");
    try {
      byte[] base = random(32 << 20, 7);
      String etag = block(name).upload(BinaryData.fromBytes(base)).getETag();
      byte[] replacement = random(33 << 20, 8);
      HttpRequest request =
          HttpRequest.newBuilder(URI.create(url(name, "")))
              .header("x-ms-version", X_MS_VERSION)
              .GET()
              .build();
      Map<String, Object> d = new LinkedHashMap<>();
      HttpResponse<InputStream> response =
          http.send(request, HttpResponse.BodyHandlers.ofInputStream());
      d.put("status", response.statusCode());
      byte[] got = new byte[replacement.length + (4 << 20)];
      int n = 0;
      try (InputStream in = response.body()) {
        while (n < (1 << 20)) {
          int r = in.read(got, n, (1 << 20) - n);
          if (r < 0) {
            break;
          }
          n += r;
        }
        d.put(
            "replace",
            attempt(
                () ->
                    block(name)
                        .uploadWithResponse(
                            new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(replacement))
                                .setRequestConditions(ifMatch(etag)),
                            null,
                            Context.NONE)
                        .getValue()
                        .getETag()));
        Thread.sleep(2000);
        int r;
        while ((r = in.read(got, n, Math.min(64 << 10, got.length - n))) > 0) {
          n += r;
        }
        d.put("ended", "eof");
      } catch (IOException e) {
        d.put("ended", e.getClass().getSimpleName() + ": " + e.getMessage());
      }
      d.put("bytesRead", n);
      d.put("beginVersionLength", base.length);
      d.put("prefixOfBeginVersion", Arrays.equals(Arrays.copyOf(got, n), Arrays.copyOf(base, n)));
      emit("streamedReadAcrossReplace", "result", d);
    } finally {
      delete(name);
    }
  }

  /**
   * What a Block Blob request does to an Append Blob, and the reverse: whether Put Blob can replace
   * a catalog object kept as an Append Blob (a catalog made before the Block Blob mode).
   */
  void typeChange() throws Exception {
    String name = name("type-change");
    String name2 = name("type-change-block");
    try {
      AppendBlobClient appendBlob = append(name);
      appendBlob.create();
      String etag =
          appendBlob
              .appendBlockWithResponse(
                  new ByteArrayInputStream(bytes("abc")),
                  3,
                  null,
                  new AppendBlobRequestConditions(),
                  null,
                  Context.NONE)
              .getValue()
              .getETag();
      Map<String, Object> putBlobIfMatch =
          attempt(
              () ->
                  block(name)
                      .uploadWithResponse(
                          new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("replaced")))
                              .setRequestConditions(ifMatch(etag)),
                          null,
                          Context.NONE)
                      .getValue()
                      .getETag());
      Map<String, Object> putBlobUnconditioned =
          attempt(
              () ->
                  block(name)
                      .uploadWithResponse(
                          new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("over"))),
                          null,
                          Context.NONE)
                      .getValue()
                      .getETag());
      emit(
          "typeChange",
          "putBlobIfMatchOverAppendBlob",
          putBlobIfMatch,
          "putBlobUnconditionedOverAppendBlob",
          putBlobUnconditioned,
          "typeAfter",
          String.valueOf(blobs.getBlobClient(name).getProperties().getBlobType()),
          "content",
          new String(download(name), StandardCharsets.UTF_8));

      String blockEtag = block(name2).upload(BinaryData.fromBytes(bytes("block"))).getETag();
      Map<String, Object> appendOnBlock =
          attempt(
              () ->
                  append(name2)
                      .appendBlockWithResponse(
                          new ByteArrayInputStream(bytes("x")),
                          1,
                          null,
                          new AppendBlobRequestConditions().setIfMatch(blockEtag),
                          null,
                          Context.NONE));
      Map<String, Object> createAppendOverBlock =
          attempt(
              () ->
                  append(name2)
                      .createWithResponse(
                          new AppendBlobCreateOptions().setRequestConditions(ifMatch(blockEtag)),
                          null,
                          Context.NONE)
                      .getValue()
                      .getETag());
      emit(
          "typeChange",
          "appendBlockOnBlockBlob",
          appendOnBlock,
          "createAppendBlobIfMatchOverBlockBlob",
          createAppendOverBlock,
          "typeAfter",
          String.valueOf(blobs.getBlobClient(name2).getProperties().getBlobType()));
    } finally {
      delete(name);
      delete(name2);
    }
  }

  /**
   * An Install and a checkpoint each way, at catalog objects of a few sizes: an Install today is
   * one Append Block of its frame (conditioned on position and ETag), by Put Blob the object's
   * bytes and the frame, written whole (If-Match); a checkpoint today stages a temp Append Blob
   * (Put Blob, Append Block) and renames it onto the object (If-Match on the destination; on a
   * hierarchical namespace only), by Put Blob one request. And a Get Blob Properties, the round
   * trip.
   */
  void latency() throws Exception {
    int samples = Integer.parseInt(System.getenv().getOrDefault("AZURE_PROBE_SAMPLES", "20"));
    List<Integer> sizes = new ArrayList<>();
    for (String c :
        System.getenv()
            .getOrDefault("AZURE_PROBE_SIZES", "16384,262144,1048576,4194304")
            .split(",")) {
      sizes.add(Integer.parseInt(c.trim()));
    }
    boolean renames = renameWorks();
    com.azure.storage.file.datalake.DataLakeFileSystemClient fs =
        new com.azure.storage.file.datalake.DataLakeFileSystemClientBuilder()
            .endpoint("https://" + account + ".dfs.core.windows.net")
            .fileSystemName(container)
            .sasToken(sas)
            .buildClient();
    String small = name("rtt");
    block(small).upload(BinaryData.fromBytes(bytes("x")));
    List<Double> rtt = new ArrayList<>();
    for (int i = 0; i < samples; i++) {
      long t = System.nanoTime();
      block(small).getProperties();
      rtt.add(ms(t));
    }
    emit("latency", "op", "getBlobProperties", "ms", summary(rtt));
    delete(small);
    byte[] frame = random(150, 1);
    for (int size : sizes) {
      byte[] object = random(size, size);
      // an Install today: Append Block of the frame
      String an = name("lat-install-append-" + size);
      AppendBlobClient ab = append(an);
      ab.create();
      ab.appendBlock(new ByteArrayInputStream(object), object.length);
      BlobProperties ap = ab.getProperties();
      String etag = ap.getETag();
      long length = ap.getBlobSize();
      List<Double> appendMs = new ArrayList<>();
      for (int i = 0; i < samples; i++) {
        long t = System.nanoTime();
        etag =
            ab.appendBlockWithResponse(
                    new ByteArrayInputStream(frame),
                    frame.length,
                    md5(frame),
                    new AppendBlobRequestConditions().setAppendPosition(length).setIfMatch(etag),
                    null,
                    Context.NONE)
                .getValue()
                .getETag();
        appendMs.add(ms(t));
        length += frame.length;
      }
      delete(an);
      // an Install by Put Blob: the object and the frame, whole
      String bn = name("lat-install-put-" + size);
      BlockBlobClient bb = block(bn);
      String bEtag = bb.upload(BinaryData.fromBytes(object)).getETag();
      byte[] extended = concat(object, frame);
      List<Double> putMs = new ArrayList<>();
      for (int i = 0; i < samples; i++) {
        long t = System.nanoTime();
        bEtag = putBlob(bb, extended, bEtag);
        putMs.add(ms(t));
      }
      // a checkpoint by Put Blob of the object
      List<Double> checkpointPutMs = new ArrayList<>();
      for (int i = 0; i < samples; i++) {
        long t = System.nanoTime();
        bEtag = putBlob(bb, object, bEtag);
        checkpointPutMs.add(ms(t));
      }
      delete(bn);
      // a checkpoint today: temp Append Blob, Append Block, rename onto the object
      List<Double> renameMs = new ArrayList<>();
      if (renames) {
        String dir = name("lat-rename-" + size);
        String target = dir + "/catalog";
        String tEtag = block(target).upload(BinaryData.fromBytes(object)).getETag();
        for (int i = 0; i < samples; i++) {
          long t = System.nanoTime();
          String temp = dir + "/.catalog.cas-" + i + ".tmp";
          AppendBlobClient tb = append(temp);
          String staged =
              tb.createWithResponse(
                      new AppendBlobCreateOptions()
                          .setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*")),
                      null,
                      Context.NONE)
                  .getValue()
                  .getETag();
          staged =
              tb.appendBlockWithResponse(
                      new ByteArrayInputStream(object),
                      object.length,
                      md5(object),
                      new AppendBlobRequestConditions().setAppendPosition(0L).setIfMatch(staged),
                      null,
                      Context.NONE)
                  .getValue()
                  .getETag();
          tEtag =
              fs.getFileClient(temp)
                  .renameWithResponse(
                      null,
                      target,
                      new com.azure.storage.file.datalake.models.DataLakeRequestConditions()
                          .setIfMatch(staged),
                      new com.azure.storage.file.datalake.models.DataLakeRequestConditions()
                          .setIfMatch(tEtag),
                      null,
                      Context.NONE)
                  .getHeaders()
                  .getValue(com.azure.core.http.HttpHeaderName.ETAG);
          renameMs.add(ms(t));
        }
        deleteUnder(dir);
      }
      emit(
          "latency",
          "objectBytes",
          size,
          "installByAppendBlockMs",
          summary(appendMs),
          "installByPutBlobMs",
          summary(putMs),
          "checkpointByPutBlobMs",
          summary(checkpointPutMs),
          "checkpointByStagedRenameMs",
          renames ? summary(renameMs) : "no rename on this account");
    }
  }

  private String putBlob(BlockBlobClient blob, byte[] content, String ifMatch) {
    return blob.uploadWithResponse(
            new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(content))
                .setContentMd5(md5(content))
                .setRequestConditions(ifMatch(ifMatch)),
            null,
            Context.NONE)
        .getValue()
        .getETag();
  }

  /** Whether the account has a hierarchical namespace, where the Data Lake rename is atomic. */
  private boolean renameWorks() {
    return new BlobServiceClientBuilder()
        .endpoint("https://" + account + ".blob.core.windows.net")
        .sasToken(sas)
        .buildClient()
        .getAccountInfo()
        .isHierarchicalNamespaceEnabled();
  }

  /**
   * The fork's ADLSFileIO on this account, at an {@code abfss://} and a {@code wasbs://} location:
   * each FileIO call the catalog and the tables make, and the atomic writes.
   */
  void adlsFileIO() throws Exception {
    for (String scheme : List.of("abfss", "wasbs")) {
      String host = account + ("abfss".equals(scheme) ? ".dfs" : ".blob") + ".core.windows.net";
      Map<String, String> props = new LinkedHashMap<>();
      props.put("adls.sas-token." + account + ".dfs.core.windows.net", sas);
      props.put("adls.sas-token." + account + ".blob.core.windows.net", sas);
      String dir = scheme + "://" + container + "@" + host + "/" + name("fileio-" + scheme);
      String loc = dir + "/data/file.parquet";
      String loc2 = dir + "/data/sub/file2.parquet";
      String atomic = dir + "/catalog";
      ADLSFileIO io = new ADLSFileIO(props);
      try {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put(
            "createOrOverwrite",
            attempt(
                () -> {
                  try (OutputStream o = io.newOutputFile(loc).createOrOverwrite()) {
                    o.write(random(3 << 20, 1));
                  }
                  return null;
                }));
        d.put(
            "create",
            attempt(
                () -> {
                  try (OutputStream o = io.newOutputFile(loc2).create()) {
                    o.write(bytes("second"));
                  }
                  return null;
                }));
        d.put("exists", attempt(() -> io.newInputFile(loc).exists()));
        d.put("getLength", attempt(() -> io.newInputFile(loc).getLength()));
        d.put(
            "read",
            attempt(
                () -> {
                  try (SeekableInputStream in = io.newInputFile(loc).newStream()) {
                    byte[] all = in.readAllBytes();
                    return Arrays.equals(all, random(3 << 20, 1));
                  }
                }));
        d.put(
            "rangeRead",
            attempt(
                () -> {
                  InputFile f = io.newInputFile(loc);
                  try (SeekableInputStream in = f.newStream()) {
                    byte[] b = new byte[100];
                    ((org.apache.iceberg.io.RangeReadable) in).readFully(1000, b, 0, 100);
                    return Arrays.equals(b, Arrays.copyOfRange(random(3 << 20, 1), 1000, 1100));
                  }
                }));
        d.put(
            "listPrefix",
            attempt(
                () -> {
                  List<String> names = new ArrayList<>();
                  for (FileInfo info : io.listPrefix(dir)) {
                    names.add(info.location().substring(dir.length()) + ":" + info.size());
                  }
                  return names;
                }));
        d.put(
            "listPrefixPartialName",
            attempt(
                () -> {
                  List<String> names = new ArrayList<>();
                  for (FileInfo info : io.listPrefix(dir + "/data/fi")) {
                    names.add(info.location().substring(dir.length()));
                  }
                  return names;
                }));
        // atomic writes
        AtomicIO a = new AtomicIO(io);
        d.put("atomicCreate", attempt(() -> a.write(atomic + ".page", null, "CREATE", "page")));
        d.put("casCreate", attempt(() -> a.write(atomic, null, "CAS", "ckpt|")));
        Map<String, Object> appendTarget = new LinkedHashMap<>();
        String appendLoc = atomic + ".appendblob";
        appendTarget.put(
            "sdkCreateAppendBlob",
            attempt(
                () ->
                    append(
                            appendLoc.substring(
                                (scheme + "://" + container + "@" + host + "/").length()))
                        .create()));
        appendTarget.put(
            "append", attempt(() -> a.write(appendLoc, a.snapshot(appendLoc), "APPEND", "rec|")));
        appendTarget.put(
            "casReplace",
            attempt(() -> a.write(appendLoc, a.snapshot(appendLoc), "CAS", "ckpt2|")));
        d.put("atomicOnAnAppendBlob", appendTarget);
        d.put(
            "deleteFile",
            attempt(
                () -> {
                  io.deleteFile(loc2);
                  return "exists after: " + io.newInputFile(loc2).exists();
                }));
        d.put(
            "deleteFiles",
            attempt(
                () -> {
                  io.deleteFiles(List.of(loc));
                  return "exists after: " + io.newInputFile(loc).exists();
                }));
        d.put(
            "deletePrefix",
            attempt(
                () -> {
                  io.deletePrefix(dir);
                  List<String> left = new ArrayList<>();
                  for (com.azure.storage.blob.models.BlobItem item :
                      blobs.listBlobs(
                          new ListBlobsOptions()
                              .setPrefix(dir.substring(dir.indexOf(".net/") + 5) + "/"),
                          null)) {
                    left.add(item.getName());
                  }
                  return "blobs left: " + left.size();
                }));
        emit("adlsFileIO", "scheme", scheme, "calls", d);
      } finally {
        for (com.azure.storage.blob.models.BlobItem item :
            blobs.listBlobs(
                new ListBlobsOptions().setPrefix(dir.substring(dir.indexOf(".net/") + 5) + "/"),
                null)) {
          delete(item.getName());
        }
        for (com.azure.storage.blob.models.BlobItem item :
            blobs.listBlobs(
                new ListBlobsOptions().setPrefix(dir.substring(dir.indexOf(".net/") + 5)), null)) {
          delete(item.getName());
        }
        io.close();
      }
    }
  }

  /**
   * The Data Lake rename the fork's CAS ends with, onto a file whose parent directory exists (on a
   * flat namespace, a marker blob that Create Directory writes) and onto one whose parent does not:
   * whether it lands, honours its destination condition, and what it leaves.
   */
  void renameOnto() throws Exception {
    com.azure.storage.file.datalake.DataLakeFileSystemClient fs =
        new com.azure.storage.file.datalake.DataLakeFileSystemClientBuilder()
            .endpoint("https://" + account + ".dfs.core.windows.net")
            .fileSystemName(container)
            .sasToken(sas)
            .buildClient();
    String dir = name("rename");
    try {
      Map<String, Object> mkdir = attempt(() -> fs.createDirectory(dir).getDirectoryPath());
      String target = dir + "/catalog";
      String e1 =
          block(target)
              .uploadWithResponse(
                  new BlockBlobSimpleUploadOptions(BinaryData.fromBytes(bytes("old"))),
                  null,
                  Context.NONE)
              .getValue()
              .getETag();
      String temp = dir + "/.catalog.tmp";
      AppendBlobClient t = append(temp);
      t.create();
      t.appendBlock(new ByteArrayInputStream(bytes("new")), 3);
      Map<String, Object> rename =
          attempt(
              () ->
                  fs.getFileClient(temp)
                      .renameWithResponse(
                          null,
                          target,
                          null,
                          new com.azure.storage.file.datalake.models.DataLakeRequestConditions()
                              .setIfMatch(e1),
                          null,
                          Context.NONE)
                      .getValue()
                      .getFilePath());
      Map<String, Object> after =
          attempt(
              () ->
                  new String(download(target), StandardCharsets.UTF_8)
                      + " type="
                      + blobs.getBlobClient(target).getProperties().getBlobType()
                      + " tempExists="
                      + blobs.getBlobClient(temp).exists());
      String temp2 = dir + "/.catalog.tmp2";
      AppendBlobClient t2 = append(temp2);
      t2.create();
      Map<String, Object> stale =
          attempt(
              () ->
                  fs.getFileClient(temp2)
                      .renameWithResponse(
                          null,
                          target,
                          null,
                          new com.azure.storage.file.datalake.models.DataLakeRequestConditions()
                              .setIfMatch(e1),
                          null,
                          Context.NONE));
      emit(
          "renameOnto",
          "createDirectory",
          mkdir,
          "renameWithParent",
          rename,
          "after",
          after,
          "renameWithStaleIfMatch",
          stale);
    } finally {
      deleteUnder(dir);
    }
  }

  /** Deletes the blobs under {@code prefix}, a directory's after its children. */
  private void deleteUnder(String prefix) {
    List<String> names = new ArrayList<>();
    for (com.azure.storage.blob.models.BlobItem item :
        blobs.listBlobs(new ListBlobsOptions().setPrefix(prefix), null)) {
      names.add(item.getName());
    }
    names.sort((a, b) -> Integer.compare(b.length(), a.length()));
    names.forEach(this::delete);
  }

  /** Deletes what earlier probe runs left under {@code AZURE_PROBE_CLEAN}'s prefixes. */
  void cleanup() {
    for (String prefix : System.getenv().getOrDefault("AZURE_PROBE_CLEAN", "").split(",")) {
      if (prefix.startsWith("probe-")) {
        deleteUnder(prefix);
        emit("cleanup", "prefix", prefix);
      }
    }
  }

  /** Atomic writes through a FileIO, by strategy name. */
  private static final class AtomicIO {
    private final ADLSFileIO io;

    AtomicIO(ADLSFileIO io) {
      this.io = io;
    }

    InputFile snapshot(String location) {
      InputFile f = io.newInputFile(location);
      f.getLength();
      return f;
    }

    String write(String location, InputFile from, String strategy, String content)
        throws IOException {
      byte[] b = bytes(content);
      org.apache.iceberg.io.AtomicOutputFile out =
          io.newOutputFile(from != null ? from : io.newInputFile(location));
      Supplier<InputStream> source = () -> new ByteArrayInputStream(b);
      InputFile written =
          out.writeAtomic(
              out.prepare(
                  source, org.apache.iceberg.io.AtomicOutputFile.Strategy.valueOf(strategy)),
              source);
      try (SeekableInputStream in = written.newStream()) {
        return new String(in.readAllBytes(), StandardCharsets.UTF_8);
      }
    }
  }
}
