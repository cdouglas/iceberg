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
package org.apache.iceberg;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileIOParser;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.JsonUtil;

/**
 * The FileIO of a metadata table's task rebuilt from JSON, as Flink ships each split of a metadata
 * table: the JSON its parser read, from which each use of the task loads a FileIO for that use
 * alone, closed when the use ends. Nothing else knows of such a FileIO to close it, so the task
 * holds none between uses, and a task whose rows are never read (a split whose read failed on an
 * earlier task, or was cancelled with its job) loads none.
 *
 * <p>A task planned in the process reads with its table's FileIO instead, which the table's owner
 * closes.
 */
final class RebuiltTaskIO implements Serializable {
  private final String json;

  RebuiltTaskIO(JsonNode json) {
    Preconditions.checkArgument(
        json != null && json.isObject(), "Invalid JSON node for FileIO: %s", json);
    // FileIOParser's own field: a task without it fails as it is read, not when it is used
    JsonUtil.getString("io-impl", json);
    try {
      this.json = JsonUtil.mapper().writeValueAsString(json);
    } catch (JsonProcessingException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Writes a task's FileIO: the JSON a rebuilt task's parser read, as it read it, or else the
   * planned task's FileIO.
   */
  static void toJson(FileIO planned, RebuiltTaskIO rebuilt, JsonGenerator generator)
      throws IOException {
    if (rebuilt != null) {
      generator.writeRawValue(rebuilt.json);
    } else {
      FileIOParser.toJson(planned, generator);
    }
  }

  /** What {@code use} returns, from a FileIO loaded for it and closed once it returns. */
  <T> T apply(Function<FileIO, T> use) {
    try (FileIO io = load()) {
      return use.apply(io);
    }
  }

  /**
   * The rows {@code read} reads, each iterator of them with a FileIO loaded for it, which is closed
   * when the iterator closes, when the rows close (a reader may close either: Flink's closes only
   * the iterator it took), or when they fail to open.
   */
  <T> CloseableIterable<T> rows(Function<FileIO, CloseableIterable<T>> read) {
    CloseableGroup reads = new CloseableGroup();
    return new CloseableIterable<>() {
      @Override
      public CloseableIterator<T> iterator() {
        FileIO io = load();
        CloseableIterable<T> rows = null;
        CloseableIterator<T> iterator;
        try {
          rows = read.apply(io);
          iterator = rows.iterator();
        } catch (RuntimeException e) {
          throw closing(e, rows, io);
        }

        Read<T> opened = new Read<>(io, rows, iterator);
        synchronized (reads) {
          reads.addCloseable(opened);
        }

        return opened;
      }

      @Override
      public void close() throws IOException {
        synchronized (reads) {
          reads.close();
        }
      }
    };
  }

  private FileIO load() {
    return FileIOParser.fromJson(json, null);
  }

  /** Returns {@code failure} once {@code rows}, if made, and {@code io} are closed. */
  private static RuntimeException closing(
      RuntimeException failure, CloseableIterable<?> rows, FileIO io) {
    for (AutoCloseable resource : Arrays.asList(rows, io)) {
      if (resource != null) {
        try {
          resource.close();
        } catch (Exception e) {
          failure.addSuppressed(e);
        }
      }
    }

    return failure;
  }

  /** An iterator of the rows, which closes them and the FileIO loaded for it, once. */
  private static final class Read<T> implements CloseableIterator<T> {
    private final FileIO io;
    private final CloseableIterable<T> rows;
    private final CloseableIterator<T> iterator;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private Read(FileIO io, CloseableIterable<T> rows, CloseableIterator<T> iterator) {
      this.io = io;
      this.rows = rows;
      this.iterator = iterator;
    }

    @Override
    public boolean hasNext() {
      return iterator.hasNext();
    }

    @Override
    public T next() {
      return iterator.next();
    }

    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        try (FileIO ownIO = io;
            CloseableIterable<T> ownRows = rows) {
          iterator.close();
        }
      }
    }
  }
}
