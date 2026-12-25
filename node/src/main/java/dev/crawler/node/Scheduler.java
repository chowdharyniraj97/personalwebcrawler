package dev.crawler.node;

import dev.crawler.frontier.DueRecord;
import dev.crawler.frontier.FrontierStores;
import dev.crawler.urlcore.RegisteredDomain;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import lombok.extern.slf4j.Slf4j;
import org.rocksdb.RocksDBException;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Moves due URLs from the stores of the partitions this node owns into the host queues.
 *
 * <p>One platform thread, since it mostly calls RocksDB, which is native code and would pin a
 * virtual thread. Each pass goes through the owned partitions one at a time, each under its
 * partition's guard, so a revocation waits for that partition's step instead of closing the store
 * under it.
 *
 * <p>For one partition, a pass:
 *
 * <ol>
 *   <li>Scans due WAITING URLs, skipping those whose host queue has no room left, counting the URLs
 *       this pass already accepted for that host. Skipped URLs stay WAITING for a later pass.
 *   <li>Queues them. Only this thread adds URLs and fetch threads only remove them, so the room
 *       counted in step 1 is normally still there; a URL refused anyway just stays WAITING.
 *   <li>Marks only the queued URLs IN_PROGRESS, in one batch.
 * </ol>
 *
 * <p>Queueing before marking is safe because the whole step holds the partition's guard, and a
 * fetch result for this partition is written under the same guard. A fetch thread may take and
 * download a URL during the step, but cannot write its result until the step, marking included, is
 * done. So a result never lands before its URL is marked, which would leave a second index entry
 * behind.
 *
 * <p>No failure leaves a URL stuck IN_PROGRESS while the node runs: a crash before marking leaves
 * it WAITING; a crash after marking is undone when the store reopens; a failed mark leaves it
 * WAITING, at worst queued twice, a duplicate fetch.
 */
@Slf4j
@Component
class Scheduler implements SmartLifecycle {
  private final FrontierStores stores;
  private final PartitionGuards guards;
  private final HostQueues queues;
  private final Clock clock;
  private final SchedulerProperties properties;

  private volatile Thread thread;

  Scheduler(
      FrontierStores stores,
      PartitionGuards guards,
      HostQueues queues,
      Clock clock,
      SchedulerProperties properties) {
    this.stores = stores;
    this.guards = guards;
    this.queues = queues;
    this.clock = clock;
    this.properties = properties;
  }

  /** One pass over every owned partition. */
  void passOnce() {
    for (var partition : guards.owned()) {
      try {
        guards.ifOwned(partition, () -> schedule(partition));
      } catch (RocksDBException e) {
        // The URLs stay WAITING, so the next pass tries again.
        log.error("Scheduling partition {} failed", partition, e);
      }
    }
  }

  private void schedule(int partition) throws RocksDBException {
    var store = stores.get(partition);
    var hostOf = new HashMap<Long, String>();
    var acceptedPerHost = new HashMap<String, Integer>();

    var accepted =
        store.scanDue(
            clock.millis(),
            properties.batchSize(),
            properties.maxExamined(),
            entry -> {
              var host = RegisteredDomain.ofUrl(entry.record().getUrl());
              var taken = acceptedPerHost.getOrDefault(host, 0);
              if (taken >= queues.remainingCapacity(host)) {
                return false;
              }
              acceptedPerHost.put(host, taken + 1);
              hostOf.put(entry.fingerprint(), host);
              return true;
            });
    if (accepted.isEmpty()) {
      return;
    }

    var queued = new ArrayList<DueRecord>(accepted.size());
    for (var entry : accepted) {
      if (queues.offer(partition, hostOf.get(entry.fingerprint()), entry)) {
        queued.add(entry);
      }
    }
    // Only what was queued: a URL refused by its queue stays WAITING and comes back next pass.
    store.markInProgress(queued);
    log.debug("Partition {}: queued {} URLs", partition, queued.size());
  }

  private void run() {
    var interval = properties.interval();
    while (!Thread.currentThread().isInterrupted()) {
      passOnce();
      try {
        Thread.sleep(interval);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    log.info("Scheduler stopped");
  }

  @Override
  public void start() {
    thread = Thread.ofPlatform().name("scheduler").start(this::run);
    log.info("Scheduler started, a pass every {}", properties.interval());
  }

  /** Stops after the current pass; waits for it. */
  @Override
  public void stop() {
    var running = thread;
    if (running == null) {
      return;
    }
    running.interrupt();
    try {
      running.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    thread = null;
  }

  @Override
  public boolean isRunning() {
    return thread != null;
  }
}
