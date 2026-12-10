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

import java.io.Serializable;
import java.util.AbstractList;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
import java.util.Set;
import java.util.function.Function;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * An immutable list of an immutable base list's items followed by items appended to them, which a
 * longer list may extend in place.
 *
 * <p>The lists appended from one another form a lineage: they share the base, which none copies,
 * and an array of the appended items, each list a prefix of it. Appending k items to the newest
 * list of a lineage costs O(k), amortized, rather than a copy of every item. Appending to a list
 * that another list of its lineage already extended starts a lineage of its own, copying only the
 * items appended to the base.
 *
 * <p>A keyed list also indexes its items by a key that no two of them share: the base's items by an
 * index given with the base, which must map exactly the base's items' keys to them, and the
 * appended items by an index the lineage shares, in which each list ignores the items past its end.
 * {@link #asMap()} is then a map of this list's items by key whose lookups cost O(1), with nothing
 * copied, however long the list.
 *
 * <p>Thread safe: a list reads only its own prefix of the shared array, which no append writes, and
 * its fields are final, so another thread that is handed the list sees the items written before it
 * was made. The lineage's index is concurrent.
 *
 * <p>A list serializes as an immutable copy of its items, and its map as an immutable copy of its
 * entries.
 */
final class AppendedList<E> extends AbstractList<E> implements RandomAccess, Serializable {
  private final Lineage<E> lineage;
  private final Object[] appended;
  private final int size;

  /** What the lists of a lineage share. */
  private static final class Lineage<E> {
    private final List<E> base;
    private final int baseSize;
    private final Map<Long, E> baseIndex;
    private final Function<E, Long> key;
    // the position in the appended items of each appended item's key; null for an unkeyed lineage
    private final Map<Long, Integer> appendedIndex;
    // how many items of the lineage's newest array its lists hold, guarded by this
    private int used;

    private Lineage(List<E> base, Map<Long, E> baseIndex, Function<E, Long> key, int used) {
      this.base = base;
      this.baseSize = base.size();
      this.baseIndex = baseIndex;
      this.key = key;
      this.appendedIndex = key != null ? Maps.newConcurrentMap() : null;
      this.used = used;
    }
  }

  private AppendedList(Lineage<E> lineage, Object[] appended, int size) {
    this.lineage = lineage;
    this.appended = appended;
    this.size = size;
  }

  /**
   * The list of {@code base}'s items, to append to: {@code base} itself if it is an {@code
   * AppendedList}, else a lineage of its own over {@code base}, which must not change.
   */
  static <E> AppendedList<E> of(List<E> base) {
    if (base instanceof AppendedList) {
      return (AppendedList<E>) base;
    }

    return new AppendedList<>(new Lineage<>(base, null, null, 0), new Object[0], base.size());
  }

  /**
   * The keyed list of {@code base}'s items, to append to: {@code base} itself if it is a keyed
   * {@code AppendedList}, else a lineage of its own over {@code base}, which must not change, with
   * {@code baseIndex}, which must not change and must map exactly the keys of {@code base}'s items
   * to them.
   */
  static <E> AppendedList<E> of(List<E> base, Map<Long, E> baseIndex, Function<E, Long> key) {
    if (base instanceof AppendedList && ((AppendedList<E>) base).lineage.key != null) {
      return (AppendedList<E>) base;
    }

    return new AppendedList<>(new Lineage<>(base, baseIndex, key, 0), new Object[0], base.size());
  }

  /**
   * This list then {@code item}: in place if this is the newest list of its lineage, else in a
   * lineage of its own.
   *
   * @throws IllegalArgumentException if the list is keyed and holds an item with {@code item}'s key
   */
  AppendedList<E> plus(E item) {
    Preconditions.checkNotNull(item, "Cannot append null");
    Long itemKey = null;
    if (lineage.key != null) {
      itemKey = Preconditions.checkNotNull(lineage.key.apply(item), "Cannot append a null key");
      Preconditions.checkArgument(
          !asMap().containsKey(itemKey), "Cannot append a second item with key %s", itemKey);
    }

    int count = appendedCount();
    synchronized (lineage) {
      if (lineage.used == count) {
        // the lineage's newest list: no list holds the items past it, so write in place
        Object[] target =
            count < appended.length ? appended : Arrays.copyOf(appended, capacity(count + 1));
        target[count] = item;
        if (itemKey != null) {
          lineage.appendedIndex.put(itemKey, count);
        }

        lineage.used = count + 1;
        return new AppendedList<>(lineage, target, size + 1);
      }
    }

    // another list extended this one: the items past this list's end are not this list's, so
    // start a lineage of this list's items, sharing the base
    Lineage<E> fork = new Lineage<>(lineage.base, lineage.baseIndex, lineage.key, count + 1);
    Object[] target = new Object[capacity(count + 1)];
    System.arraycopy(appended, 0, target, 0, count);
    target[count] = item;
    if (itemKey != null) {
      for (int pos = 0; pos <= count; pos += 1) {
        @SuppressWarnings("unchecked")
        E appendedItem = (E) target[pos];
        fork.appendedIndex.put(fork.key.apply(appendedItem), pos);
      }
    }

    return new AppendedList<>(fork, target, size + 1);
  }

  /**
   * Whether {@code prefix} is this list's first {@code prefix.size()} items, the same objects,
   * because this list was appended to it: it is this list's lineage's base, or a list of the
   * lineage no longer than this one. False says nothing: the lists may still be equal.
   */
  boolean extendsList(List<?> prefix) {
    if (prefix == lineage.base) {
      return true;
    }

    return prefix instanceof AppendedList
        && ((AppendedList<?>) prefix).lineage == lineage
        && prefix.size() <= size;
  }

  /**
   * This list's items by key, which no two share.
   *
   * @throws IllegalStateException if the list is not keyed
   */
  Map<Long, E> asMap() {
    Preconditions.checkState(lineage.key != null, "Cannot index an unkeyed list");
    return new Index();
  }

  private int appendedCount() {
    return size - lineage.baseSize;
  }

  private static int capacity(int needed) {
    return Math.max(needed, Math.max(8, needed + (needed >> 1)));
  }

  @Override
  @SuppressWarnings("unchecked")
  public E get(int index) {
    Preconditions.checkElementIndex(index, size);
    int baseSize = lineage.baseSize;
    return index < baseSize ? lineage.base.get(index) : (E) appended[index - baseSize];
  }

  @Override
  public int size() {
    return size;
  }

  private Object writeReplace() {
    return ImmutableList.copyOf(this);
  }

  /** The list's items by key. */
  private final class Index extends AbstractMap<Long, E> implements Serializable {
    @Override
    @SuppressWarnings("unchecked")
    public E get(Object key) {
      if (!(key instanceof Long)) {
        return null;
      }

      E item = lineage.baseIndex.get(key);
      if (item != null) {
        return item;
      }

      Integer pos = lineage.appendedIndex.get(key);
      // an item past this list's end is another list's
      return pos != null && pos < appendedCount() ? (E) appended[pos] : null;
    }

    @Override
    public boolean containsKey(Object key) {
      return get(key) != null;
    }

    @Override
    public int size() {
      return size;
    }

    @Override
    public Set<Entry<Long, E>> entrySet() {
      return new AbstractSet<>() {
        @Override
        public Iterator<Entry<Long, E>> iterator() {
          Iterator<E> items = AppendedList.this.iterator();
          return new Iterator<>() {
            @Override
            public boolean hasNext() {
              return items.hasNext();
            }

            @Override
            public Entry<Long, E> next() {
              E item = items.next();
              return new SimpleImmutableEntry<>(lineage.key.apply(item), item);
            }
          };
        }

        @Override
        public int size() {
          return size;
        }
      };
    }

    private Object writeReplace() {
      return ImmutableMap.copyOf(this);
    }
  }
}
