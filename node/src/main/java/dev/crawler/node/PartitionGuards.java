package dev.crawler.node;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.rocksdb.RocksDBException;
import org.springframework.stereotype.Component;

/**
 * One guard per partition this node owns, so that a partition's store is never closed while some
 * thread is using it, and nothing writes for a partition after it has been taken away.
 *
 * <p>Short steps that touch a partition's store or changelog run through {@link #ifOwned}: a
 * scheduler pass, and later the writing of a fetch result. Revocation runs through {@link #revoke},
 * which takes the same lock, marks the partition not owned and then closes it. So a step either
 * finishes before revocation, or starts after it and is skipped; it is never half done when the
 * store closes. Revocation waits only for a step in progress, which takes milliseconds, never for a
 * download.
 *
 * <p>A partition assigned again gets a new guard. A thread still waiting on the old one finds it
 * not owned and skips.
 */
@Component
class PartitionGuards {
  private final ConcurrentHashMap<Integer, Guard> guards = new ConcurrentHashMap<>();

  /** Work on a partition's store, which may fail like any RocksDB call. */
  @FunctionalInterface
  interface StoreWork {
    void run() throws RocksDBException;
  }

  /** Marks the partition owned, after its store has been opened. */
  void assigned(int partition) {
    guards.put(partition, new Guard());
  }

  /**
   * Runs {@code work} while holding the partition's guard, if the partition is still owned.
   *
   * @return whether the work ran
   */
  boolean ifOwned(int partition, StoreWork work) throws RocksDBException {
    var guard = guards.get(partition);
    if (guard == null) {
      return false;
    }
    guard.lock.lock();
    try {
      if (!guard.owned) {
        return false;
      }
      work.run();
      return true;
    } finally {
      guard.lock.unlock();
    }
  }

  /**
   * Waits for any work in progress on the partition, marks it not owned, then runs {@code
   * whileLocked}, such as dropping its queues and closing its store. Does nothing for a partition
   * that is not owned.
   */
  void revoke(int partition, Runnable whileLocked) {
    var guard = guards.remove(partition);
    if (guard == null) {
      return;
    }
    guard.lock.lock();
    try {
      guard.owned = false;
      whileLocked.run();
    } finally {
      guard.lock.unlock();
    }
  }

  /** The partitions owned right now, as a snapshot. */
  List<Integer> owned() {
    return List.copyOf(guards.keySet());
  }

  private static final class Guard {
    private final ReentrantLock lock = new ReentrantLock();

    /** Read and written only while holding {@link #lock}. */
    private boolean owned = true;
  }
}
