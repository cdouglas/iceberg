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
package org.apache.iceberg.rest;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.CatalogTransaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A transaction's expiry cleans up, once the transaction commits, against the table the catalog
 * committed it into, not the transaction's metadata. A REST server applies a transaction's updates
 * to the table as it is when the request arrives: a {@code remove-snapshots} update carries no
 * requirement on the table's other snapshots, so it lands after another writer's commit that the
 * transaction never read. When that commit reaches the files of the snapshot the expiry removed, a
 * cleanup against the transaction's metadata deletes files the table holds. So for an expiry in a
 * catalog transaction, on a table of it or in a transaction nested in one, whose metadata is what
 * the catalog transaction staged.
 *
 * <p>History: S1 appends a; S2, staged (on no branch), appends s; S3 appends b. Writer Y's
 * transaction expires S2; writer X commits on S2's files just before Y's commit arrives.
 */
class TestTransactionExpiryCleanup {
  private static final Namespace NS = Namespace.of("ns");
  private static final TableIdentifier ID = TableIdentifier.of(NS, "t");
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.LongType.get()));

  private final InMemoryFileIO io = new InMemoryFileIO();
  private String warehouse;
  private InMemoryCatalog backend;
  private RESTCatalog rest;

  /** Run on the server, once, just before it applies the next table update or transaction. */
  private final AtomicReference<Runnable> beforeUpdate = new AtomicReference<>();

  private long s2;
  private String s2List;
  private String fileS;

  @BeforeEach
  void before() {
    warehouse = "mem://wh-" + UUID.randomUUID();
    backend = new InMemoryCatalog();
    backend.initialize("backend", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse));
    backend.createNamespace(NS);
    RESTCatalogAdapter adapter =
        new RESTCatalogAdapter(backend) {
          @Override
          public <T extends RESTResponse> T handleRequest(
              Route route,
              Map<String, String> vars,
              HTTPRequest httpRequest,
              Class<T> responseType,
              Consumer<Map<String, String>> responseHeaders) {
            if (route == Route.UPDATE_TABLE || route == Route.COMMIT_TRANSACTION) {
              Runnable race = beforeUpdate.getAndSet(null);
              if (race != null) {
                race.run();
              }
            }
            return super.handleRequest(route, vars, httpRequest, responseType, responseHeaders);
          }
        };
    rest = new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), config -> adapter);
    rest.initialize(
        "rest",
        Map.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            CatalogProperties.FILE_IO_IMPL,
            InMemoryFileIO.class.getName()));

    Table table = rest.createTable(ID, SCHEMA, PartitionSpec.unpartitioned());
    table.newFastAppend().appendFile(dataFile("a")).commit();
    long s1 = table.currentSnapshot().snapshotId();
    DataFile staged = dataFile("s");
    table.newFastAppend().appendFile(staged).stageOnly().commit();
    table.refresh();
    s2 =
        StreamSupport.stream(table.snapshots().spliterator(), false)
            .mapToLong(Snapshot::snapshotId)
            .filter(id -> id != s1)
            .findFirst()
            .orElseThrow();
    s2List = table.snapshot(s2).manifestListLocation();
    fileS = staged.location();
    table.newFastAppend().appendFile(dataFile("b")).commit();
  }

  @AfterEach
  void after() throws IOException {
    rest.close();
    backend.close();
  }

  private DataFile dataFile(String name) {
    String path = warehouse + "/data/" + name + ".parquet";
    try (OutputStream out = io.newOutputFile(path).createOrOverwrite()) {
      out.write(new byte[] {1, 2, 3});
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(path)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(3)
        .withRecordCount(1)
        .build();
  }

  private static Set<String> liveFiles(Table table, String branch) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(branch).planFiles()) {
      return StreamSupport.stream(tasks.spliterator(), false)
          .map(task -> task.file().location())
          .collect(Collectors.toSet());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The transaction Y expires S2 in. */
  enum Expiring {
    TABLE_TRANSACTION,
    /** On a table of a catalog transaction. */
    CATALOG_TRANSACTION,
    /** In a table's transaction nested in a catalog transaction. */
    NESTED_TRANSACTION;

    void expire(RESTCatalog catalog, long snapshotId) {
      if (this == TABLE_TRANSACTION) {
        Transaction txn = catalog.loadTable(ID).newTransaction();
        txn.expireSnapshots().expireSnapshotId(snapshotId).commit();
        txn.commitTransaction();
        return;
      }

      CatalogTransaction catalogTx =
          catalog.createTransaction(CatalogTransaction.IsolationLevel.SNAPSHOT);
      Table table = catalogTx.asCatalog().loadTable(ID);
      if (this == NESTED_TRANSACTION) {
        Transaction nested = table.newTransaction();
        nested.expireSnapshots().expireSnapshotId(snapshotId).commit();
        nested.commitTransaction();
      } else {
        table.expireSnapshots().expireSnapshotId(snapshotId).commit();
      }
      catalogTx.commitTransaction();
    }
  }

  @ParameterizedTest
  @EnumSource(Expiring.class)
  void keepsTheFilesOfASnapshotCherryPickedMeanwhile(Expiring expiring) {
    beforeUpdate.set(() -> backend.loadTable(ID).manageSnapshots().cherrypick(s2).commit());

    expiring.expire(rest, s2);

    assertThat(beforeUpdate.get()).as("X raced Y").isNull();
    Table now = backend.loadTable(ID);
    assertThat(now.snapshot(s2)).as("Y expired S2").isNull();
    assertThat(io.fileExists(s2List)).as("Y cleaned up S2").isFalse();
    assertThat(liveFiles(now, "main")).as("s, cherry-picked onto main").contains(fileS);
    assertThat(io.fileExists(fileS)).as("s, live on main").isTrue();
  }

  @ParameterizedTest
  @EnumSource(Expiring.class)
  void keepsTheFilesOfABranchCommittedOnTheSnapshotMeanwhile(Expiring expiring) {
    beforeUpdate.set(
        () -> {
          Table table = backend.loadTable(ID);
          table.manageSnapshots().createBranch("br", s2).commit();
          table.newFastAppend().appendFile(dataFile("c")).toBranch("br").commit();
        });

    expiring.expire(rest, s2);

    assertThat(beforeUpdate.get()).as("X raced Y").isNull();
    Table now = backend.loadTable(ID);
    assertThat(now.snapshot(s2)).as("Y expired S2").isNull();
    assertThat(io.fileExists(s2List)).as("Y cleaned up S2").isFalse();
    assertThat(liveFiles(now, "br")).as("s, on br").contains(fileS);
    assertThat(io.fileExists(fileS)).as("s, live on br").isTrue();
  }
}
