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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;

public class TestAppendedList {
  private static final Function<Long, Long> KEY = Function.identity();

  private static AppendedList<Long> keyed(long... items) {
    List<Long> base = LongStream.of(items).boxed().collect(ImmutableList.toImmutableList());
    Map<Long, Long> index =
        base.stream()
            .collect(ImmutableMap.toImmutableMap(Function.identity(), Function.identity()));
    return AppendedList.of(base, index, KEY);
  }

  private static AppendedList<Long> plusAll(AppendedList<Long> list, long... items) {
    AppendedList<Long> result = list;
    for (long item : items) {
      result = result.plus(item);
    }

    return result;
  }

  @Test
  public void aListIsItsBaseThenWhatWasAppended() {
    List<Long> base = ImmutableList.of(1L, 2L);
    AppendedList<Long> list = AppendedList.of(base);
    assertThat(list).isEqualTo(base);
    assertThat(list.extendsList(base)).isTrue();

    AppendedList<Long> longer = list.plus(3L).plus(4L);
    assertThat(longer).containsExactly(1L, 2L, 3L, 4L);
    assertThat(longer.extendsList(base)).isTrue();
    assertThat(longer.extendsList(list)).isTrue();
    assertThat(list.extendsList(longer)).isFalse();
    assertThat(list).containsExactly(1L, 2L);
    assertThat(AppendedList.of(longer)).isSameAs(longer);
    assertThatThrownBy(() -> longer.get(4))
        .isInstanceOf(IndexOutOfBoundsException.class)
        .hasMessage("index (4) must be less than size (4)");
    assertThatThrownBy(() -> longer.add(5L))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(null);
  }

  @Test
  public void aListAppendedToTwiceKeepsEachAppendApart() {
    AppendedList<Long> base = AppendedList.of(ImmutableList.of(1L));
    AppendedList<Long> first = base.plus(2L).plus(3L);
    AppendedList<Long> second = base.plus(4L);
    AppendedList<Long> third = first.plus(5L);
    AppendedList<Long> fourth = base.plus(2L).plus(6L);

    assertThat(base).containsExactly(1L);
    assertThat(first).containsExactly(1L, 2L, 3L);
    assertThat(second).containsExactly(1L, 4L);
    assertThat(third).containsExactly(1L, 2L, 3L, 5L);
    assertThat(fourth).containsExactly(1L, 2L, 6L);

    // the first append extends in place; the others start lineages of their own over the base
    assertThat(third.extendsList(first)).isTrue();
    assertThat(second.extendsList(first)).isFalse();
    assertThat(second.extendsList(ImmutableList.of(1L))).isFalse();
    assertThat(fourth.extendsList(first)).isFalse();
    assertThat(second.plus(7L)).containsExactly(1L, 4L, 7L);
  }

  @Test
  public void aKeyedListLooksItemsUpInItsBaseAndWhatWasAppended() {
    AppendedList<Long> base = keyed(10L, 20L);
    AppendedList<Long> list = plusAll(base, 30L, 40L);
    AppendedList<Long> fork = base.plus(50L);

    Map<Long, Long> index = list.asMap();
    assertThat(index).hasSize(4).containsOnlyKeys(10L, 20L, 30L, 40L);
    assertThat(index.get(20L)).isEqualTo(20L);
    assertThat(index.get(40L)).isEqualTo(40L);
    assertThat(index.get(50L)).isNull();
    assertThat(index.get("40")).isNull();
    assertThat(index.containsKey(30L)).isTrue();
    assertThat(index.keySet()).containsExactly(10L, 20L, 30L, 40L);
    assertThat(index).isEqualTo(ImmutableMap.of(10L, 10L, 20L, 20L, 30L, 30L, 40L, 40L));

    // items appended past a list's end, by a longer list of its lineage, are not the list's
    assertThat(base.asMap()).containsOnlyKeys(10L, 20L);
    assertThat(base.asMap().get(30L)).isNull();
    assertThat(plusAll(base, 30L).asMap()).containsOnlyKeys(10L, 20L, 30L);
    assertThat(fork.asMap()).containsOnlyKeys(10L, 20L, 50L);
    assertThat(fork.asMap().get(30L)).isNull();
  }

  @Test
  public void aKeyedListRefusesASecondItemWithAKey() {
    AppendedList<Long> list = plusAll(keyed(1L, 2L), 3L);
    assertThatThrownBy(() -> list.plus(2L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot append a second item with key 2");
    assertThatThrownBy(() -> list.plus(3L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot append a second item with key 3");
    assertThatThrownBy(() -> AppendedList.of(ImmutableList.of(1L)).asMap())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot index an unkeyed list");
  }

  @Test
  public void aListSerializesAsACopy() throws IOException, ClassNotFoundException {
    AppendedList<Long> list = plusAll(keyed(1L, 2L), 3L);
    Object copy = roundTrip(list);
    assertThat(copy).isInstanceOf(ImmutableList.class).isEqualTo(list);

    Object index = roundTrip(list.asMap());
    assertThat(index).isInstanceOf(ImmutableMap.class).isEqualTo(list.asMap());
  }

  @Test
  public void appendsFromManyThreadsKeepEachListWhole() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(8);
    try {
      for (int round = 0; round < 20; round += 1) {
        Random random = new Random(round);
        List<AppendedList<Long>> lists = Lists.newArrayList();
        lists.add(keyed(0L));
        for (int step = 0; step < 50; step += 1) {
          AppendedList<Long> from = lists.get(random.nextInt(lists.size()));
          long next = 1000L * (step + 1);
          List<Future<AppendedList<Long>>> appends = Lists.newArrayList();
          for (int thread = 0; thread < 8; thread += 1) {
            long item = next + thread;
            appends.add(pool.submit(() -> from.plus(item).plus(item + 500)));
          }

          int inPlace = 0;
          for (int thread = 0; thread < 8; thread += 1) {
            AppendedList<Long> appended = appends.get(thread).get();
            List<Long> expected = Lists.newArrayList(from);
            expected.add(next + thread);
            expected.add(next + thread + 500);
            assertThat(appended).isEqualTo(expected);
            assertThat(appended.asMap())
                .isEqualTo(
                    expected.stream()
                        .collect(Collectors.toMap(Function.identity(), Function.identity())));
            inPlace += appended.extendsList(from) ? 1 : 0;
            lists.add(appended);
          }

          // only one append may extend a list in place
          assertThat(inPlace).isLessThanOrEqualTo(1);
        }

        // every list still holds what it held when made
        for (AppendedList<Long> list : lists) {
          for (int pos = 0; pos < list.size(); pos += 1) {
            assertThat(list.asMap().get(list.get(pos))).isEqualTo(list.get(pos));
          }
        }
      }
    } finally {
      pool.shutdownNow();
    }
  }

  private static Object roundTrip(Object object) throws IOException, ClassNotFoundException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(object);
    }

    try (ObjectInputStream in =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return in.readObject();
    }
  }
}
