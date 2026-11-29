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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.hadoop.hdds.utils.db.RocksDatabase.ColumnFamily;
import org.apache.hadoop.hdds.utils.db.managed.ManagedReadOptions;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksIterator;
import org.apache.hadoop.hdds.utils.db.managed.ManagedSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Scans a column family (optionally restricted to a prefix) with multiple
 * threads.
 *
 * <p>Design: split up front, never synchronize per element.
 * <ol>
 *   <li>Take one RocksDB snapshot shared by all splits.</li>
 *   <li>Compute disjoint split ranges from SST metadata
 *       ({@link RDBTableSplitter}).</li>
 *   <li>Each split gets its own {@link RDBSplitIterator} with native bounds,
 *       the shared snapshot and fillCache=false.</li>
 *   <li>Parallelism is min(requested, splits, configured cap).</li>
 *   <li>Every iterator is closed exactly once; the snapshot is released only
 *       after all split tasks have finished.</li>
 * </ol>
 * The consumer may be invoked concurrently from different threads (one thread
 * per split at a time), so it must be thread-safe. Keys within a split are
 * delivered in sorted order; there is no ordering across splits.
 */
public final class RDBParallelScanner {
  private static final Logger LOG =
      LoggerFactory.getLogger(RDBParallelScanner.class);
  /** Over-split a little so that uneven splits balance across threads. */
  static final int SPLITS_PER_THREAD = 4;
  /** Ranges smaller than this keep their SST-based splits. */
  static final long MIN_SIZE_SPLIT_RANGE_BYTES = 8L << 20;
  /** Size-based splits are at least this large. */
  static final long MIN_SIZE_SPLIT_BYTES = 2L << 20;
  /** Binary search steps per size-based boundary; each step is one approximate-size call for all boundaries. */
  static final int SIZE_SEARCH_STEPS = 24;

  private RDBParallelScanner() {
  }

  /** Summary of a scan, for metrics and tests. */
  public static final class Result {
    private final int splits;
    private final int threads;
    private final long keys;
    private final int iteratorsOpened;
    private final int iteratorsClosed;
    private final boolean snapshotReleased;

    Result(int splits, int threads, long keys, int iteratorsOpened,
        int iteratorsClosed, boolean snapshotReleased) {
      this.splits = splits;
      this.threads = threads;
      this.keys = keys;
      this.iteratorsOpened = iteratorsOpened;
      this.iteratorsClosed = iteratorsClosed;
      this.snapshotReleased = snapshotReleased;
    }

    public int getSplits() {
      return splits;
    }

    public int getThreads() {
      return threads;
    }

    public long getKeys() {
      return keys;
    }

    public int getIteratorsOpened() {
      return iteratorsOpened;
    }

    public int getIteratorsClosed() {
      return iteratorsClosed;
    }

    public boolean isSnapshotReleased() {
      return snapshotReleased;
    }

    @Override
    public String toString() {
      return "splits=" + splits + ", threads=" + threads + ", keys=" + keys
          + ", opened=" + iteratorsOpened + ", closed=" + iteratorsClosed;
    }
  }

  /** @return the key range covered by {@code prefix} (all keys if null). */
  static KeyRange prefixRange(byte[] prefix) {
    if (prefix == null || prefix.length == 0) {
      return new KeyRange(null, null);
    }
    return new KeyRange(prefix,
        RDBStoreAbstractIterator.getNextHigherPrefix(prefix));
  }

  /** Compute the split ranges a scan with {@code threads} threads would use, without scanning. */
  public static List<KeyRange> computeSplits(RocksDatabase db, ColumnFamily family, KeyRange range, int threads)
      throws RocksDatabaseException {
    if (threads <= 1) {
      return Collections.singletonList(range);
    }
    final List<KeyRange> ranges = new ArrayList<>();
    for (RDBTableSplitter.WeightedRange r : planSplits(db, family, range, threads)) {
      ranges.add(r.getRange());
    }
    return ranges;
  }

  /**
   * Split from SST metadata. When the SST files give fewer splits than threads, as for one bucket inside a few large
   * SSTs, split by RocksDB's approximate sizes instead. Each split opens its own iterator, so SST-based splits are kept
   * whenever there are enough of them.
   */
  private static List<RDBTableSplitter.WeightedRange> planSplits(RocksDatabase db, ColumnFamily family,
      KeyRange range, int cap) throws RocksDatabaseException {
    final int wanted = cap * SPLITS_PER_THREAD;
    final List<RDBTableSplitter.WeightedRange> bySst =
        RDBTableSplitter.splitWeighted(db.getLiveFilesMetaData(), family.getName(), range, wanted);
    if (bySst.size() >= cap) {
      return bySst;
    }
    final List<RDBTableSplitter.WeightedRange> bySize;
    try {
      bySize = splitBySize(db, family, range, wanted);
    } catch (RocksDatabaseException e) {
      // Size-based splits only improve balance, so fall back to the SST-based splits.
      LOG.warn("Failed to split {} {} by approximate sizes, using {} SST-based splits", family.getName(), range,
          bySst.size(), e);
      return bySst;
    }
    if (bySize.size() <= bySst.size()) {
      return bySst;
    }
    LOG.debug("Parallel scan of {} {}: {} SST-based splits for {} threads, using {} size-based splits instead",
        family.getName(), range, bySst.size(), cap, bySize.size());
    return bySize;
  }

  /**
   * Split {@code range} into up to {@code wanted} ranges of near-equal approximate size. The sizes come from the
   * live DB rather than the scan's snapshot; like any split boundary, they affect balance, not which keys are read.
   */
  static List<RDBTableSplitter.WeightedRange> splitBySize(RocksDatabase db, ColumnFamily family, KeyRange range,
      int wanted) throws RocksDatabaseException {
    final byte[] first;
    final byte[] last;
    try (ManagedReadOptions options = new ManagedReadOptions(range.getStart(), range.getEnd())) {
      options.setTotalOrderSeek(true);
      try (ManagedRocksIterator it = db.newIterator(family, options)) {
        it.get().seekToFirst();
        if (!it.get().isValid()) {
          // An empty range; on an I/O error checkStatus throws, and planSplits keeps the SST-based splits.
          RocksDatabase.checkStatus(it, range);
          return Collections.singletonList(new RDBTableSplitter.WeightedRange(range, 0L));
        }
        first = it.get().key();
        it.get().seekToLast();
        if (!it.get().isValid()) {
          RocksDatabase.checkStatus(it, range);
          return Collections.singletonList(new RDBTableSplitter.WeightedRange(range, 0L));
        }
        last = it.get().key();
      }
    }
    // The smallest key after the last key, so that [first, end) covers every key in the range.
    final byte[] end = Arrays.copyOf(last, last.length + 1);
    final long total = db.getApproximateSizes(family, Collections.singletonList(new KeyRange(first, end)))[0];
    if (total < MIN_SIZE_SPLIT_RANGE_BYTES) {
      return Collections.singletonList(new RDBTableSplitter.WeightedRange(range, total));
    }
    final int n = (int) Math.min(wanted, total / MIN_SIZE_SPLIT_BYTES);
    final List<byte[]> boundaries = RDBTableSplitter.sizeQuantiles(first, end, n, keys -> {
      final List<KeyRange> before = new ArrayList<>(keys.size());
      for (byte[] k : keys) {
        before.add(new KeyRange(first, k));
      }
      return db.getApproximateSizes(family, before);
    }, SIZE_SEARCH_STEPS);
    final long bytes = total / (boundaries.size() + 1);
    final List<RDBTableSplitter.WeightedRange> ranges = new ArrayList<>(boundaries.size() + 1);
    byte[] start = range.getStart();
    for (byte[] b : boundaries) {
      ranges.add(new RDBTableSplitter.WeightedRange(new KeyRange(start, b), bytes));
      start = b;
    }
    ranges.add(new RDBTableSplitter.WeightedRange(new KeyRange(start, range.getEnd()), bytes));
    return ranges;
  }

  /** Counts iterators opened and closed, to verify none leak. */
  private static final class Counters {
    private final AtomicInteger opened = new AtomicInteger();
    private final AtomicInteger closed = new AtomicInteger();
  }

  private static final class ScanContext {
    private final RocksDatabase db;
    private final ColumnFamily family;
    private final ManagedSnapshot snapshot;
    private final IteratorType type;
    private final Consumer<Table.KeyValue<byte[], byte[]>> consumer;
    private final Counters counters = new Counters();

    ScanContext(RocksDatabase db, ColumnFamily family, ManagedSnapshot snapshot,
        IteratorType type, Consumer<Table.KeyValue<byte[], byte[]>> consumer) {
      this.db = db;
      this.family = family;
      this.snapshot = snapshot;
      this.type = type;
      this.consumer = consumer;
    }
  }

  public static Result scan(RocksDatabase db, ColumnFamily family,
      byte[] prefix, int requestedThreads, ParallelScanConfig config,
      Consumer<Table.KeyValue<byte[], byte[]>> consumer)
      throws RocksDatabaseException {
    return scan(db, family, prefix, requestedThreads, IteratorType.KEY_AND_VALUE, config, consumer);
  }

  public static Result scan(RocksDatabase db, ColumnFamily family,
      byte[] prefix, int requestedThreads, IteratorType type,
      ParallelScanConfig config,
      Consumer<Table.KeyValue<byte[], byte[]>> consumer)
      throws RocksDatabaseException {
    final KeyRange range = prefixRange(prefix);
    final int cap = config.parallelism(requestedThreads, Integer.MAX_VALUE);
    final ManagedSnapshot snapshot = db.newSnapshot();
    final ScanContext ctx = new ScanContext(db, family, snapshot, type, consumer);
    final List<RDBTableSplitter.WeightedRange> ranges;
    final int threads;
    long keys = 0;
    try {
      // Disabled or single-threaded: one range, i.e. a plain sequential scan.
      ranges = cap <= 1
          ? Collections.singletonList(new RDBTableSplitter.WeightedRange(range, 0L))
          : planSplits(db, family, range, cap);
      threads = config.parallelism(requestedThreads, ranges.size());
      LOG.debug("Parallel scan of {} {}: {} splits, {} threads",
          family.getName(), range, ranges.size(), threads);
      if (threads <= 1) {
        final AtomicBoolean aborted = new AtomicBoolean();
        for (RDBTableSplitter.WeightedRange r : ranges) {
          keys += scanRange(ctx, r.getRange(), aborted);
        }
      } else {
        keys = scanInParallel(ctx, ranges, threads);
      }
    } finally {
      // All split tasks have completed here, so this is after the last
      // iterator close.
      snapshot.close();
    }
    return new Result(ranges.size(), threads, keys, ctx.counters.opened.get(),
        ctx.counters.closed.get(), snapshot.isReleased());
  }

  private static long scanInParallel(ScanContext ctx, List<RDBTableSplitter.WeightedRange> ranges, int threads)
      throws RocksDatabaseException {
    // Schedule largest splits first (LPT) so smaller splits fill in the tail.
    final List<RDBTableSplitter.WeightedRange> scheduled = new ArrayList<>(ranges);
    scheduled.sort(Comparator.comparingLong(RDBTableSplitter.WeightedRange::getEstimatedBytes).reversed());
    final AtomicInteger threadId = new AtomicInteger();
    final ExecutorService pool = Executors.newFixedThreadPool(threads, r -> {
      final Thread t = new Thread(r, "ParallelScan-" + ctx.family.getName()
          + "-" + threadId.getAndIncrement());
      t.setDaemon(true);
      return t;
    });
    final AtomicBoolean aborted = new AtomicBoolean();
    final List<Future<Long>> futures = new ArrayList<>(scheduled.size());
    try {
      for (RDBTableSplitter.WeightedRange wr : scheduled) {
        final KeyRange r = wr.getRange();
        futures.add(pool.submit(() -> scanRange(ctx, r, aborted)));
      }
      long keys = 0;
      Throwable failure = null;
      for (Future<Long> f : futures) {
        try {
          keys += f.get();
        } catch (ExecutionException e) {
          aborted.set(true);
          if (failure == null) {
            failure = e.getCause();
          } else if (failure != e.getCause()) {
            // The same consumer exception may be thrown by several tasks.
            failure.addSuppressed(e.getCause());
          }
        } catch (InterruptedException e) {
          aborted.set(true);
          Thread.currentThread().interrupt();
          failure = failure == null ? e : failure;
          break;
        }
      }
      if (failure instanceof RocksDatabaseException) {
        throw (RocksDatabaseException) failure;
      } else if (failure instanceof RuntimeException) {
        throw (RuntimeException) failure;
      } else if (failure instanceof Error) {
        throw (Error) failure;
      } else if (failure != null) {
        throw new RocksDatabaseException("Parallel scan failed", (Exception) failure);
      }
      return keys;
    } finally {
      pool.shutdown();
      awaitQuietly(pool);
    }
  }

  private static void awaitQuietly(ExecutorService pool) {
    boolean interrupted = false;
    while (true) {
      try {
        if (pool.awaitTermination(1, TimeUnit.MINUTES)) {
          break;
        }
        LOG.warn("Waiting for parallel scan tasks to finish");
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static long scanRange(ScanContext ctx, KeyRange range,
      AtomicBoolean aborted) throws RocksDatabaseException {
    if (aborted.get()) {
      return 0;
    }
    long count = 0;
    RDBSplitIterator it = null;
    try {
      if (ctx.db.isClosed()) {
        throw new RocksDatabaseException("RocksDatabase is closed");
      }
      it = new RDBSplitIterator(
          ctx.db, ctx.family, ctx.snapshot, range, ctx.type);
      ctx.counters.opened.incrementAndGet();
      while (it.hasNext() && !aborted.get()) {
        if (ctx.db.isClosed()) {
          throw new RocksDatabaseException("RocksDatabase is closed");
        }
        ctx.consumer.accept(it.nextUnchecked());
        count++;
      }
      if (!aborted.get()) {
        it.checkStatus();
      }
    } catch (Throwable t) {
      aborted.set(true);
      throw t;
    } finally {
      if (it != null) {
        it.close();
        ctx.counters.closed.incrementAndGet();
      }
    }
    return count;
  }
}
