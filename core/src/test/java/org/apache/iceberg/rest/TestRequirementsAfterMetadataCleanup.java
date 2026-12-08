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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A REST client's schema and spec updates require the current schema and default spec ids its base
 * had. Those requirements hold only while an id names one schema or spec: an expiry that cleans
 * expired metadata may remove the schema or spec with the highest id, once the table has gone back
 * to an older one, and if a new schema or spec then took that id, a client that read the removed
 * one would pass them and undo the changes made since.
 */
class TestRequirementsAfterMetadataCleanup {
  private static final Namespace NS = Namespace.of("ns");
  private static final TableIdentifier ID = TableIdentifier.of(NS, "t");
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()), required(2, "data", Types.StringType.get()));

  private InMemoryCatalog backend;
  private RESTCatalog rest;

  /** What a client whose base names the removed schema or spec commits. */
  enum StaleUpdate {
    RENAME,
    ADD_COLUMN
  }

  @BeforeEach
  void before() {
    backend = new InMemoryCatalog();
    backend.initialize(
        "backend", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "mem://wh-" + UUID.randomUUID()));
    backend.createNamespace(NS);
    RESTCatalogAdapter adapter = new RESTCatalogAdapter(backend);
    rest = new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), config -> adapter);
    rest.initialize(
        "rest",
        Map.of(
            CatalogProperties.URI,
            "http://localhost:8181",
            CatalogProperties.FILE_IO_IMPL,
            InMemoryFileIO.class.getName()));
  }

  @AfterEach
  void after() throws IOException {
    rest.close();
    backend.close();
  }

  @ParameterizedTest
  @EnumSource(StaleUpdate.class)
  void aSchemaUpdateOnASchemaAnExpiryRemovedFails(StaleUpdate update) {
    Table table = rest.createTable(ID, SCHEMA);
    table.updateSchema().addColumn("x", Types.IntegerType.get()).commit();
    Table stale = rest.loadTable(ID); // reads schema 1: id, data, x

    // another writer drops x, which makes schema 0 current again, expires with metadata cleanup,
    // and renames a column: a new schema, with no new column
    Table other = rest.loadTable(ID);
    other.updateSchema().deleteColumn("x").commit();
    other.expireSnapshots().cleanExpiredMetadata(true).commit();
    other.updateSchema().renameColumn("data", "payload").commit();
    Types.StructType expected = other.schema().asStruct();

    assertThatThrownBy(
            () -> {
              if (update == StaleUpdate.RENAME) {
                stale.updateSchema().renameColumn("x", "y").commit();
              } else {
                stale.updateSchema().addColumn("z", Types.LongType.get()).commit();
              }
            })
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: current schema changed: expected id 1 != 2");
    assertThat(rest.loadTable(ID).schema().asStruct())
        .as("The other writer's drop and rename must stand")
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @EnumSource(StaleUpdate.class)
  void aSpecUpdateOnASpecAnExpiryRemovedFails(StaleUpdate update) {
    Table table =
        rest.createTable(ID, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("id").build());
    table.updateSpec().addField("data").commit();
    Table stale = rest.loadTable(ID); // reads spec 1: id, data

    // another writer removes data, which makes spec 0 the default again, expires with metadata
    // cleanup, and renames a partition field: a new spec, with no new partition field
    Table other = rest.loadTable(ID);
    other.updateSpec().removeField("data").commit();
    other.expireSnapshots().cleanExpiredMetadata(true).commit();
    other.updateSpec().renameField("id", "id_part").commit();
    PartitionSpec expected = other.spec();

    assertThatThrownBy(
            () -> {
              if (update == StaleUpdate.RENAME) {
                stale.updateSpec().renameField("data", "data_part").commit();
              } else {
                stale.updateSpec().addField(Expressions.bucket("id", 4)).commit();
              }
            })
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining(
            "Requirement failed: default partition spec changed: expected id 1 != 2");
    assertThat(rest.loadTable(ID).spec().compatibleWith(expected))
        .as("The other writer's removal and rename must stand")
        .isTrue();
  }

  /** apache/iceberg#18677, whose server applies a transaction's updates to one builder. */
  @Test
  void aTransactionThatRemovesAnUnusedSchemaAndAddsAColumnLands() {
    Table table = rest.createTable(ID, SCHEMA);
    table.updateSchema().addColumn("col_to_delete", Types.IntegerType.get()).commit();
    table.updateSchema().deleteColumn("col_to_delete").commit();

    Transaction transaction = table.newTransaction();
    transaction.expireSnapshots().cleanExpiredMetadata(true).commit();
    transaction.updateSchema().addColumn("new_col", Types.LongType.get()).commit();
    transaction.commitTransaction();

    Table loaded = rest.loadTable(ID);
    assertThat(loaded.schema().findField("new_col")).isNotNull();
    assertThat(loaded.schemas()).containsKey(loaded.schema().schemaId());
  }

  @Test
  void aTransactionThatRemovesAnUnusedSpecAndAddsAFieldLands() {
    Table table = rest.createTable(ID, SCHEMA);
    table.updateSpec().addField("id").commit();
    table.updateSpec().removeField("id").commit();

    Transaction transaction = table.newTransaction();
    transaction.expireSnapshots().cleanExpiredMetadata(true).commit();
    transaction.updateSpec().addField("data").commit();
    transaction.commitTransaction();

    assertThat(rest.loadTable(ID).spec().fields())
        .extracting(PartitionField::name)
        .containsExactly("data");
  }
}
