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

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.util.Context;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClientBuilder;
import com.azure.storage.file.datalake.models.DataLakeRequestConditions;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.azure.AzureProperties;
import org.apache.iceberg.common.DynConstructors;
import org.apache.iceberg.io.AtomicOutputFile;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsAtomicOperations;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.SerializableFunction;
import org.apache.iceberg.util.SerializableMap;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** FileIO implementation backed by Azure Data Lake Storage Gen2. */
public class ADLSFileIO implements DelegateFileIO, SupportsAtomicOperations {

  private static final Logger LOG = LoggerFactory.getLogger(ADLSFileIO.class);
  private static final String DEFAULT_METRICS_IMPL =
      "org.apache.iceberg.hadoop.HadoopMetricsContext";

  private static final HttpClient HTTP = HttpClient.createDefault();
  private static final HttpHeaderName IS_HNS_ENABLED =
      HttpHeaderName.fromString("x-ms-is-hns-enabled");

  private AzureProperties azureProperties;
  private MetricsContext metrics = MetricsContext.nullMetrics();
  private SerializableMap<String, String> properties;
  private VendedAdlsCredentialProvider vendedAdlsCredentialProvider;
  private SerializableFunction<ADLSLocation, DataLakeFileSystemClient> clientSupplier;
  private transient volatile Map<String, DataLakeFileSystemClient> clientCache;
  // Per account, whether atomic writes keep objects as Block Blobs (adls.atomic.blob-type)
  private transient volatile Map<String, Boolean> blockBlobsByAccount;

  /**
   * No-arg constructor to load the FileIO dynamically.
   *
   * <p>All fields are initialized by calling {@link ADLSFileIO#initialize(Map)} later.
   */
  public ADLSFileIO() {}

  @VisibleForTesting
  ADLSFileIO(Map<String, String> props) {
    initialize(props);
  }

  @VisibleForTesting
  ADLSFileIO(AzureProperties azureProperties) {
    this.azureProperties = azureProperties;
  }

  /**
   * Constructor with custom DataLakeFileSystemClient function.
   *
   * <p>Unlike the no-arg constructor, this constructor initializes properties and azureProperties
   * immediately, allowing immediate use without calling {@link ADLSFileIO#initialize(Map)}.
   *
   * <p>The function receives an {@link ADLSLocation} and should return an appropriate {@link
   * DataLakeFileSystemClient} for that location. Clients are cached per storage account and
   * container combination.
   *
   * @param clientSupplier function that creates a client for a given location
   */
  public ADLSFileIO(SerializableFunction<ADLSLocation, DataLakeFileSystemClient> clientSupplier) {
    this.clientSupplier = clientSupplier;
    initialize(Maps.newHashMap());
  }

  @Override
  public InputFile newInputFile(String path) {
    return new ADLSInputFile(path, fileClient(path), azureProperties, metrics);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    return new ADLSInputFile(path, length, fileClient(path), azureProperties, metrics);
  }

  @Override
  public OutputFile newOutputFile(String path) {
    return outputFile(path, 0, null, false);
  }

  /**
   * An append is one {@code AppendBlock}, whose limit is set by the client's service version; where
   * atomic writes keep Block Blobs nothing appends, and no limit applies.
   */
  @Override
  public long maxAppendBytes(String location) {
    if (blockBlobs(location)) {
      return 0L;
    }
    return ADLSOutputFile.appendBlob(fileClient(location)).getMaxAppendBlockBytes();
  }

  /**
   * Whether every location appends: only where atomic writes keep Append Blobs whatever the account
   * ({@link AzureProperties#ADLS_ATOMIC_BLOB_TYPE} append-blob). By default the answer depends on
   * the account, which {@link #supportsAppend(String)} asks.
   */
  @Override
  public boolean supportsAppend() {
    return AzureProperties.ADLS_ATOMIC_APPEND_BLOB.equals(azureProperties.atomicBlobType());
  }

  /** Whether the location's atomic writes keep Append Blobs, which take an APPEND. */
  @Override
  public boolean supportsAppend(String location) {
    return !blockBlobs(location);
  }

  /**
   * Whether atomic writes at {@code location} keep the object as a Block Blob ({@link
   * AzureProperties#ADLS_ATOMIC_BLOB_TYPE}): as configured, or by default where the account has no
   * hierarchical namespace, which no atomic rename works without. The account is asked once (Get
   * Account Information, a request billed as other); an answer it cannot give leaves Append Blobs.
   */
  boolean blockBlobs(String location) {
    String type = azureProperties.atomicBlobType();
    if (!AzureProperties.ADLS_ATOMIC_AUTO.equals(type)) {
      return AzureProperties.ADLS_ATOMIC_BLOCK_BLOB.equals(type);
    }
    if (blockBlobsByAccount == null) {
      synchronized (this) {
        if (blockBlobsByAccount == null) {
          blockBlobsByAccount = Maps.newConcurrentMap();
        }
      }
    }
    ADLSLocation at = new ADLSLocation(location);
    return blockBlobsByAccount.computeIfAbsent(at.storageAccount(), k -> flatNamespace(at));
  }

  private boolean flatNamespace(ADLSLocation location) {
    DataLakeFileSystemClient fs = client(location);
    String hierarchical;
    try {
      // The header, not the model: the container client's StorageAccountInfo reports false
      // whatever the header says (azure-storage-blob 12.35.0)
      hierarchical =
          new BlobContainerClientBuilder()
              .pipeline(fs.getHttpPipeline())
              .endpoint(
                  fs.getFileSystemUrl().replaceFirst("^(https?://[^/]*?)\\.dfs\\.", "$1.blob."))
              .buildClient()
              .getAccountInfoWithResponse(null, Context.NONE)
              .getHeaders()
              .getValue(IS_HNS_ENABLED);
    } catch (RuntimeException e) {
      LOG.warn(
          "Cannot tell whether {} has a hierarchical namespace; atomic writes keep Append Blobs, "
              + "which need one (set {})",
          location.storageAccount(),
          AzureProperties.ADLS_ATOMIC_BLOB_TYPE,
          e);
      return false;
    }
    if (hierarchical == null) {
      LOG.warn(
          "{} does not say whether it has a hierarchical namespace; atomic writes keep Append "
              + "Blobs, which need one (set {})",
          location.storageAccount(),
          AzureProperties.ADLS_ATOMIC_BLOB_TYPE);
      return false;
    }
    return "false".equalsIgnoreCase(hierarchical);
  }

  private ADLSOutputFile outputFile(
      String path, long length, DataLakeRequestConditions conditions, boolean appendLooksUp) {
    return new ADLSOutputFile(
        path,
        fileClient(path),
        azureProperties,
        length,
        conditions,
        metrics,
        this::fileClient,
        appendLooksUp,
        () -> blockBlobs(path));
  }

  /**
   * A read's response reports the file's ETag and its length, which ADLSInputStream gives its file.
   */
  @Override
  public boolean readsRecordVersion() {
    return true;
  }

  @Override
  public AtomicOutputFile newOutputFile(InputFile replace) {
    final String path = replace.location();
    if (replace instanceof ADLSInputFile) {
      ADLSInputFile snapshot = (ADLSInputFile) replace;
      // The version the snapshot has seen, taken without a request. If-Match pins one that
      // existed, whose length is the snapshot's own (a write's, or what a lookup or read saw). One
      // that has seen none assumes the file is absent: a CAS from it lands with If-None-Match: *,
      // and an append looks the file up when it writes.
      DataLakeRequestConditions conditions = snapshot.conditions();
      if (conditions == null) {
        Long known = snapshot.knownLength();
        return outputFile(
            path,
            known != null ? known : -1L,
            new DataLakeRequestConditions().setIfNoneMatch("*"),
            true);
      }
      final long objLength = conditions.getIfMatch() != null ? replace.getLength() : -1L;
      return outputFile(path, objLength, conditions, false);
    }
    return outputFile(path, 0, null, false);
  }

  @Override
  public void deleteFile(String path) {
    // There is no specific contract about whether delete should fail
    // and other FileIO providers ignore failure.  Log the failure for
    // now as it is not a required operation for Iceberg.
    try {
      fileClient(path).delete();
    } catch (RuntimeException e) {
      LOG.warn("Failed to delete path: {}", path, e);
    }
  }

  @Override
  public Map<String, String> properties() {
    return properties.immutableMap();
  }

  public DataLakeFileSystemClient client(String path) {
    ADLSLocation location = new ADLSLocation(path);
    return client(location);
  }

  @VisibleForTesting
  DataLakeFileSystemClient client(ADLSLocation location) {
    if (clientCache == null) {
      synchronized (this) {
        if (clientCache == null) {
          clientCache = Maps.newConcurrentMap();
        }
      }
    }
    String cacheKey = location.host() + "/" + location.container().orElse("");
    return clientCache.computeIfAbsent(cacheKey, k -> buildClient(location));
  }

  private DataLakeFileSystemClient buildClient(ADLSLocation location) {
    if (clientSupplier != null) {
      return clientSupplier.apply(location);
    }

    DataLakeFileSystemClientBuilder clientBuilder =
        new DataLakeFileSystemClientBuilder().httpClient(HTTP);

    location.container().ifPresent(clientBuilder::fileSystemName);
    // Counts a conditional write's attempts, so that only a client error on its only attempt
    // refuses it (ADLSOutputFile)
    clientBuilder.addPolicy(new ADLSAttempts());
    Optional.ofNullable(vendedAdlsCredentialProvider)
        .map(p -> new VendedAzureSasCredentialPolicy(location.host(), p))
        .ifPresent(clientBuilder::addPolicy);
    azureProperties.applyClientConfiguration(location.host(), clientBuilder);

    return clientBuilder.buildClient();
  }

  private DataLakeFileClient fileClient(String path) {
    ADLSLocation location = new ADLSLocation(path);
    return client(location).getFileClient(location.path());
  }

  @Override
  public void initialize(Map<String, String> props) {
    this.properties = SerializableMap.copyOf(props);
    this.azureProperties = new AzureProperties(properties);
    initMetrics(properties);
    this.azureProperties
        .vendedAdlsCredentialProvider()
        .ifPresent(provider -> this.vendedAdlsCredentialProvider = provider);
  }

  @SuppressWarnings("CatchBlockLogException")
  private void initMetrics(Map<String, String> props) {
    // Report Hadoop metrics if Hadoop is available
    try {
      DynConstructors.Ctor<MetricsContext> ctor =
          DynConstructors.builder(MetricsContext.class)
              .hiddenImpl(DEFAULT_METRICS_IMPL, String.class)
              .buildChecked();
      MetricsContext context = ctor.newInstance("adls");
      context.initialize(props);
      this.metrics = context;
    } catch (NoClassDefFoundError | NoSuchMethodException | ClassCastException e) {
      LOG.warn(
          "Unable to load metrics class: '{}', falling back to null metrics", DEFAULT_METRICS_IMPL);
    }
  }

  @Override
  public void deleteFiles(Iterable<String> pathsToDelete) throws BulkDeletionFailureException {
    // Azure batch operations are not supported in all cases, e.g. with a user
    // delegation SAS token, so avoid using it for now

    AtomicInteger failureCount = new AtomicInteger();
    Tasks.foreach(pathsToDelete)
        .executeWith(ThreadPools.getWorkerPool())
        .noRetry()
        .suppressFailureWhenFinished()
        .onFailure(
            (file, exc) -> {
              failureCount.incrementAndGet();
              LOG.warn("Failed to delete file {}", file, exc);
            })
        .run(this::deleteFile);

    if (failureCount.get() > 0) {
      throw new BulkDeletionFailureException(failureCount.get());
    }
  }

  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    ADLSLocation location = new ADLSLocation(prefix);

    ListPathsOptions options = new ListPathsOptions();
    options.setPath(location.path());
    options.setRecursive(true);

    return () -> {
      try {
        return client(location).listPaths(options, null).stream()
            .filter(pathItem -> !pathItem.isDirectory())
            .map(
                pathItem ->
                    new FileInfo(
                        fullyQualifiedLocation(location, pathItem.getName()),
                        pathItem.getContentLength(),
                        pathItem.getCreationTime().toInstant().toEpochMilli()))
            .iterator();
      } catch (DataLakeStorageException e) {
        // other FileIO implementations return an empty iterator if nothing
        // is found, so mimic that behavior here
        if (e.getStatusCode() != 404) {
          throw e;
        }
        return Collections.emptyIterator();
      }
    };
  }

  @Override
  public void deletePrefix(String prefix) {
    ADLSLocation location = new ADLSLocation(prefix);
    try {
      client(location)
          .deleteDirectoryWithResponse(location.path(), true, null, null, Context.NONE)
          .getValue();
    } catch (DataLakeStorageException e) {
      // other FileIO implementations skip the delete if nothing is found,
      // so mimic that behavior here
      if (e.getStatusCode() != 404) {
        throw e;
      }
    }
  }

  @Override
  public void close() {
    if (vendedAdlsCredentialProvider != null) {
      vendedAdlsCredentialProvider.close();
    }

    DelegateFileIO.super.close();
  }

  private static String fullyQualifiedLocation(ADLSLocation location, String path) {
    String host = location.host();
    String authority = location.container().map(container -> container + "@" + host).orElse(host);
    return String.format("%s://%s/%s", location.scheme(), authority, path);
  }
}
