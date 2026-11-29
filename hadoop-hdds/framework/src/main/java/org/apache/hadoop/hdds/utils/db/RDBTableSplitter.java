/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.hdds.utils.db;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.rocksdb.LiveFileMetaData;

/**
 * Computes split boundaries for a parallel table scan up front, from the SST
 * file metadata of a column family. No per-element coordination is needed:
 * each returned {@link KeyRange} is disjoint, and together they cover the
 * requested range exactly.
 *
 * <p>Boundaries come from the SST files in the level with the largest total
 * overlapping byte size (ties broken by deeper level). Using {@code smallestKey}
 * of SSTs {@code 1..N-1} partitions {@code N} non-overlapping SSTs into {@code N}
 * SST-aligned ranges without creating empty or single-key gap splits. When all
 * files share the same {@code smallestKey} (e.g. overlapping L0 flushes),
 * {@code largestKey}s are used as fallback.
 */
public final class RDBTableSplitter {
  private RDBTableSplitter() {
  }

  /** Simplified SST metadata, to decouple the split logic from RocksJava. */
  static final class SstInfo {
    private final String columnFamily;
    private final int level;
    private final byte[] smallestKey;
    private final byte[] largestKey;
    private final long size;

    SstInfo(String columnFamily, int level, byte[] smallestKey,
        byte[] largestKey) {
      this(columnFamily, level, smallestKey, largestKey, 1L);
    }

    SstInfo(String columnFamily, int level, byte[] smallestKey,
        byte[] largestKey, long size) {
      this.columnFamily = columnFamily;
      this.level = level;
      this.smallestKey = smallestKey;
      this.largestKey = largestKey;
      this.size = Math.max(0L, size);
    }

    static SstInfo of(LiveFileMetaData f) {
      return new SstInfo(
          new String(f.columnFamilyName(), StandardCharsets.UTF_8),
          f.level(), f.smallestKey(), f.largestKey(), f.size());
    }

    boolean overlaps(KeyRange range) {
      final byte[] start = range.getStart();
      final byte[] end = range.getEnd();
      return (end == null || KeyRange.compare(smallestKey, end) < 0)
          && (start == null || KeyRange.compare(largestKey, start) >= 0);
    }
  }

  /** A split range paired with its estimated SST byte weight for scheduling. */
  static final class WeightedRange {
    private final KeyRange range;
    private final long estimatedBytes;

    WeightedRange(KeyRange range, long estimatedBytes) {
      this.range = range;
      this.estimatedBytes = estimatedBytes;
    }

    KeyRange getRange() {
      return range;
    }

    long getEstimatedBytes() {
      return estimatedBytes;
    }
  }

  /**
   * @param files live SST files of the DB (all column families).
   * @param columnFamily the column family name to split.
   * @param range the range to split, e.g. the prefix range.
   * @param maxSplits the maximum number of ranges to return, at least 1.
   */
  public static List<KeyRange> split(List<LiveFileMetaData> files,
      String columnFamily, KeyRange range, int maxSplits) {
    return splitInfos(toInfos(files), columnFamily, range, maxSplits);
  }

  static List<WeightedRange> splitWeighted(List<LiveFileMetaData> files, String columnFamily, KeyRange range,
      int maxSplits) {
    return splitInfosWeighted(toInfos(files), columnFamily, range, maxSplits);
  }

  private static List<SstInfo> toInfos(List<LiveFileMetaData> files) {
    final List<SstInfo> infos = new ArrayList<>(files.size());
    for (LiveFileMetaData f : files) {
      infos.add(SstInfo.of(f));
    }
    return infos;
  }

  static List<KeyRange> splitInfos(List<SstInfo> files, String columnFamily,
      KeyRange range, int maxSplits) {
    final List<WeightedRange> weighted = splitInfosWeighted(files, columnFamily, range, maxSplits);
    final List<KeyRange> ranges = new ArrayList<>(weighted.size());
    for (WeightedRange w : weighted) {
      ranges.add(w.range);
    }
    return ranges;
  }

  static List<WeightedRange> splitInfosWeighted(List<SstInfo> files, String columnFamily, KeyRange range,
      int maxSplits) {
    if (maxSplits <= 1) {
      return Collections.singletonList(new WeightedRange(range, 0L));
    }
    final int level = selectLevel(files, columnFamily, range);
    if (level < 0) {
      return Collections.singletonList(new WeightedRange(range, 0L));
    }
    final List<SstInfo> chosenFiles = new ArrayList<>();
    long totalLevelBytes = 0L;
    for (SstInfo f : files) {
      if (f.level == level && f.columnFamily.equals(columnFamily)
          && f.overlaps(range)) {
        chosenFiles.add(f);
        totalLevelBytes += f.size;
      }
    }
    final List<byte[]> sorted = new ArrayList<>(extractBoundaries(chosenFiles, range));
    if (sorted.isEmpty()) {
      return Collections.singletonList(new WeightedRange(range, totalLevelBytes));
    }
    final long[] bucketBytes = computeBucketBytes(chosenFiles, sorted);
    return buildWeightedRanges(range, sorted, bucketBytes, maxSplits);
  }

  private static int selectLevel(List<SstInfo> files, String columnFamily,
      KeyRange range) {
    final Map<Integer, Long> bytesByLevel = new HashMap<>();
    for (SstInfo f : files) {
      if (f.columnFamily.equals(columnFamily) && f.overlaps(range)) {
        bytesByLevel.put(f.level,
            bytesByLevel.getOrDefault(f.level, 0L) + f.size);
      }
    }
    int bestLevel = -1;
    long bestBytes = -1L;
    for (Map.Entry<Integer, Long> e : bytesByLevel.entrySet()) {
      final int lvl = e.getKey();
      final long bytes = e.getValue();
      if (bytes > bestBytes || (bytes == bestBytes && lvl > bestLevel)) {
        bestLevel = lvl;
        bestBytes = bytes;
      }
    }
    return bestLevel;
  }

  private static TreeSet<byte[]> extractBoundaries(List<SstInfo> levelFiles,
      KeyRange range) {
    final TreeSet<byte[]> boundaries = new TreeSet<>(KeyRange.COMPARATOR);
    if (levelFiles.size() <= 1) {
      return boundaries;
    }
    final TreeSet<byte[]> smallest = new TreeSet<>(KeyRange.COMPARATOR);
    for (SstInfo f : levelFiles) {
      if (f.smallestKey != null) {
        smallest.add(f.smallestKey);
      }
    }
    // Drop the minimum smallestKey so split 0 covers the first SST instead of
    // creating an empty [range.start, first.smallestKey) split.
    smallest.pollFirst();
    for (byte[] k : smallest) {
      addIfInside(boundaries, k, range);
    }
    if (boundaries.isEmpty()) {
      final TreeSet<byte[]> largest = new TreeSet<>(KeyRange.COMPARATOR);
      for (SstInfo f : levelFiles) {
        if (f.largestKey != null) {
          largest.add(f.largestKey);
        }
      }
      largest.pollLast();
      for (byte[] k : largest) {
        addIfInside(boundaries, k, range);
      }
    }
    return boundaries;
  }

  private static void addIfInside(TreeSet<byte[]> set, byte[] key,
      KeyRange range) {
    // A boundary equal to the range start or end would create an empty split.
    if (key != null && range.isStrictlyInside(key)) {
      set.add(Arrays.copyOf(key, key.length));
    }
  }

  /**
   * Spreads each file's bytes evenly over the buckets its key span covers. In a non-overlapping level each file is in
   * one bucket; overlapping files, e.g. L0 flushes sharing a smallestKey, cover several.
   */
  private static long[] computeBucketBytes(List<SstInfo> chosenFiles, List<byte[]> boundaries) {
    final long[] bucketBytes = new long[boundaries.size() + 1];
    for (SstInfo f : chosenFiles) {
      final int first = bucketIndex(boundaries, f.smallestKey);
      final int last = f.largestKey == null ? boundaries.size() : bucketIndex(boundaries, f.largestKey);
      final long bytes = Math.max(1L, f.size);
      final int span = last - first + 1;
      for (int i = first; i <= last; i++) {
        bucketBytes[i] += bytes / span;
      }
      bucketBytes[first] += bytes % span;
    }
    return bucketBytes;
  }

  private static int bucketIndex(List<byte[]> boundaries, byte[] key) {
    if (key == null) {
      return 0;
    }
    final int pos = Collections.binarySearch(boundaries, key, KeyRange.COMPARATOR);
    return pos >= 0 ? pos + 1 : -(pos + 1);
  }

  /**
   * Partitions atomic SST buckets into at most {@code maxSplits} contiguous ranges
   * balanced by estimated byte size rather than file count.
   */
  private static List<WeightedRange> buildWeightedRanges(KeyRange range, List<byte[]> boundaries,
      long[] bucketBytes, int maxSplits) {
    final int numBuckets = bucketBytes.length;
    if (numBuckets <= maxSplits) {
      final List<WeightedRange> out = new ArrayList<>(numBuckets);
      byte[] start = range.getStart();
      for (int i = 0; i < boundaries.size(); i++) {
        final byte[] b = boundaries.get(i);
        out.add(new WeightedRange(new KeyRange(start, b), bucketBytes[i]));
        start = b;
      }
      out.add(new WeightedRange(new KeyRange(start, range.getEnd()), bucketBytes[numBuckets - 1]));
      return out;
    }
    long remainingBytes = 0L;
    for (long b : bucketBytes) {
      remainingBytes += b;
    }
    final List<WeightedRange> out = new ArrayList<>(maxSplits);
    byte[] start = range.getStart();
    long curBytes = bucketBytes[0];
    int remainingSplits = maxSplits;
    for (int i = 1; i < numBuckets; i++) {
      final long nextBytes = bucketBytes[i];
      // Cut before bucket i once the current range plus half of bucket i reaches the average of what is left.
      if (remainingSplits > 1 && (2L * curBytes + nextBytes) * remainingSplits >= 2L * remainingBytes) {
        final byte[] cut = boundaries.get(i - 1);
        out.add(new WeightedRange(new KeyRange(start, cut), curBytes));
        start = cut;
        remainingBytes -= curBytes;
        curBytes = nextBytes;
        remainingSplits--;
      } else {
        curBytes += nextBytes;
      }
    }
    out.add(new WeightedRange(new KeyRange(start, range.getEnd()), curBytes));
    return out;
  }

  /** Approximate bytes in {@code [first, key)} for each given key. */
  @FunctionalInterface
  interface BytesBefore {
    long[] apply(List<byte[]> keys) throws RocksDatabaseException;
  }

  /**
   * Binary-search keys that cut {@code [first, end)} into up to {@code n} ranges of near-equal size, for ranges whose
   * SST files give too few boundaries (for example one bucket inside a few large SSTs). Each step bisects every
   * candidate interval at its byte-wise midpoint and asks {@code bytesBefore} for the bytes before the midpoints, in
   * one call. Size only grows with the key, so empty stretches of the key space cannot mislead the search.
   *
   * @return sorted distinct boundary keys strictly between {@code first} and {@code end}.
   */
  static List<byte[]> sizeQuantiles(byte[] first, byte[] end, int n, BytesBefore bytesBefore, int steps)
      throws RocksDatabaseException {
    if (n <= 1) {
      return Collections.emptyList();
    }
    final long total = bytesBefore.apply(Collections.singletonList(end))[0];
    if (total <= 0) {
      return Collections.emptyList();
    }
    final byte[][] lo = new byte[n - 1][];
    final byte[][] hi = new byte[n - 1][];
    Arrays.fill(lo, first);
    Arrays.fill(hi, end);
    for (int step = 0; step < steps; step++) {
      final List<byte[]> mids = new ArrayList<>(n - 1);
      for (int q = 0; q < n - 1; q++) {
        mids.add(midpoint(lo[q], hi[q]));
      }
      final long[] before = bytesBefore.apply(mids);
      for (int q = 0; q < n - 1; q++) {
        if (before[q] < total / n * (q + 1)) {
          lo[q] = mids.get(q);
        } else {
          hi[q] = mids.get(q);
        }
      }
    }
    final TreeSet<byte[]> keys = new TreeSet<>(KeyRange.COMPARATOR);
    for (byte[] k : hi) {
      if (KeyRange.compare(first, k) < 0 && KeyRange.compare(k, end) < 0) {
        keys.add(k);
      }
    }
    return new ArrayList<>(keys);
  }

  /**
   * @return the byte-wise midpoint of {@code a} and {@code b}, treating both as unsigned big-endian numbers
   *         right-padded with zeros to the same length, so that {@code a <= result <= b} when {@code a <= b}.
   */
  static byte[] midpoint(byte[] a, byte[] b) {
    final int n = Math.max(a.length, b.length) + 1;
    final int[] sum = new int[n];
    int carry = 0;
    for (int i = n - 1; i >= 0; i--) {
      final int s = (i < a.length ? a[i] & 0xFF : 0) + (i < b.length ? b[i] & 0xFF : 0) + carry;
      sum[i] = s & 0xFF;
      carry = s >>> 8;
    }
    final byte[] mid = new byte[n];
    int remainder = carry;
    for (int i = 0; i < n; i++) {
      final int v = (remainder << 8) | sum[i];
      mid[i] = (byte) (v >>> 1);
      remainder = v & 1;
    }
    // Keys that differ only in trailing zero bytes, e.g. "k" and "k\0", are equal as numbers: nothing sorts between.
    return KeyRange.compare(mid, b) <= 0 ? mid : b;
  }
}
