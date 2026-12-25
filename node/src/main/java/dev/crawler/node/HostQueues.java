package dev.crawler.node;

import dev.crawler.frontier.DueRecord;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Queued URLs per host, and a heap of hosts ordered by when each may next be fetched: the
 * politeness layer between the scheduler and the fetch threads.
 *
 * <p><b>The rule that keeps it race-free:</b> a host, once added, stays in the heap until its
 * partition is dropped. Each host has exactly one heap entry, which is either in the heap or held
 * by the one fetch thread that took it, and that thread always puts it back with {@link #complete}.
 * So:
 *
 * <ul>
 *   <li>Two threads never fetch the same host: {@link DelayQueue#take} gives an entry to one.
 *   <li>A queued URL is never left without a way to be taken: its host is always in the heap or
 *       about to be put back.
 *   <li>The scheduler never decides whether a host needs a heap entry, except once, when the host
 *       is first seen, inside {@link ConcurrentHashMap#computeIfAbsent}.
 * </ul>
 *
 * <p><b>Threads:</b> the scheduler calls {@link #offer} and {@link #isFull}; fetch threads call
 * {@link #take} or {@link #poll} and then {@link #complete}; revocation calls {@link
 * #dropPartition}. Every structure is a JDK thread-safe class, used one atomic step at a time;
 * there is no lock of our own.
 *
 * <p>Delays are measured with {@link System#nanoTime}, which {@link DelayQueue} also uses.
 */
public final class HostQueues {
  private final ConcurrentHashMap<String, Host> hosts = new ConcurrentHashMap<>();
  private final DelayQueue<HeapEntry> heap = new DelayQueue<>();
  private final int capacity;
  private final long delayNanos;
  private final long idleMaxNanos;

  /**
   * @param capacity URLs queued per host
   * @param delay wait between two fetches of one host
   * @param idleMax longest wait before an idle host is looked at again
   * @throws IllegalArgumentException if capacity is not positive, delay is negative, or idleMax is
   *     not positive or shorter than delay; a zero idleMax would make {@link #take} spin on idle
   *     hosts
   */
  public HostQueues(int capacity, Duration delay, Duration idleMax) {
    if (capacity <= 0
        || delay.isNegative()
        || !idleMax.isPositive()
        || idleMax.compareTo(delay) < 0) {
      throw new IllegalArgumentException(
          "Need capacity > 0, delay >= 0 and idleMax > 0 and >= delay, got %d, %s, %s"
              .formatted(capacity, delay, idleMax));
    }
    this.capacity = capacity;
    this.delayNanos = delay.toNanos();
    this.idleMaxNanos = idleMax.toNanos();
  }

  /**
   * Queues a URL for its host, creating the host, ready now, if it is new.
   *
   * @return false if the host's queue is full; the URL was not queued
   */
  public boolean offer(int partition, String host, DueRecord url) {
    Objects.requireNonNull(url, "url");
    var queue =
        hosts.computeIfAbsent(
            host,
            name -> {
              var created = new Host(name, partition, new LinkedBlockingQueue<>(capacity));
              heap.put(HeapEntry.readyNow(created, delayNanos));
              return created;
            });
    return queue.urls().offer(url);
  }

  /** Whether the host's queue is full. False for a host that has no queue. */
  public boolean isFull(String host) {
    return remainingCapacity(host) == 0;
  }

  /**
   * How many more URLs the host's queue takes now; the full capacity for a host that has no queue.
   * Only the scheduler adds URLs, so for the scheduler this can only grow until it offers more.
   */
  public int remainingCapacity(String host) {
    var queue = hosts.get(host);
    return queue == null ? capacity : queue.urls().remainingCapacity();
  }

  /** URLs queued for the host now. */
  int queued(String host) {
    var queue = hosts.get(host);
    return queue == null ? 0 : queue.urls().size();
  }

  /**
   * Waits for the next host that may be fetched and has a URL queued, and returns that URL. The
   * calling thread now holds the host and must call {@link #complete} when done, on every path.
   */
  public FetchTask take() throws InterruptedException {
    while (true) {
      var task = claim(heap.take());
      if (task != null) {
        return task;
      }
    }
  }

  /** Like {@link #take}, but gives up after {@code timeout}, for example to check for shutdown. */
  public Optional<FetchTask> poll(Duration timeout) throws InterruptedException {
    var deadline = System.nanoTime() + timeout.toNanos();
    while (true) {
      var entry = heap.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
      if (entry == null) {
        return Optional.empty();
      }
      var task = claim(entry);
      if (task != null) {
        return Optional.of(task);
      }
    }
  }

  /**
   * Puts the task's host back in the heap, ready after the delay, unless its partition was dropped
   * meanwhile.
   *
   * @throws IllegalStateException if this task was already completed, which would put its host in
   *     the heap twice
   */
  public void complete(FetchTask task) {
    if (!task.completed().compareAndSet(false, true)) {
      throw new IllegalStateException("Already completed: %s".formatted(task));
    }
    if (isCurrent(task.queue())) {
      heap.put(HeapEntry.readyIn(task.queue(), delayNanos, delayNanos));
    }
  }

  /**
   * Forgets every host of the partition, its queued URLs and its heap entries. A host held by a
   * fetch thread right now is not put back when that thread completes. Nothing is written to the
   * store: those URLs are IN_PROGRESS there and become WAITING when the store is next opened or
   * restored.
   *
   * <p>Called on revocation, while the scheduler is not offering URLs (decision C), so no host of
   * this partition is created meanwhile. Revocation is rare, so one pass over the heap is cheap.
   */
  public void dropPartition(int partition) {
    hosts.values().removeIf(queue -> queue.partition() == partition);
    heap.removeIf(entry -> entry.queue().partition() == partition);
  }

  /** Hosts currently known. */
  int hostCount() {
    return hosts.size();
  }

  /** Heap entries, including stale ones not yet discarded. */
  int heapSize() {
    return heap.size();
  }

  /**
   * Turns a heap entry into a task, or returns null: if the host was dropped or replaced, the entry
   * is discarded; if the host has nothing queued, it goes back after its idle delay.
   */
  private FetchTask claim(HeapEntry entry) {
    var queue = entry.queue();
    if (!isCurrent(queue)) {
      return null;
    }
    var url = queue.urls().poll();
    if (url == null) {
      heap.put(entry.idleAgain(idleMaxNanos));
      return null;
    }
    return new FetchTask(queue, url);
  }

  /**
   * Whether this is still the host's queue. After a partition is dropped and assigned again, the
   * same host name gets a new queue, and entries pointing at the old one must be discarded.
   */
  private boolean isCurrent(Host queue) {
    return hosts.get(queue.name()) == queue;
  }

  /** One host: its partition and its queued URLs. Compared by identity. */
  record Host(String name, int partition, LinkedBlockingQueue<DueRecord> urls) {
    @Override
    public boolean equals(Object other) {
      return this == other;
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }
  }

  /**
   * A host's entry in the heap: when it may next be fetched, and how long to wait next time if it
   * turns out to have nothing queued. That idle wait doubles each time, up to a maximum, and resets
   * after a fetch.
   */
  record HeapEntry(Host queue, long readyAtNanos, long idleDelayNanos) implements Delayed {
    static HeapEntry readyNow(Host queue, long idleDelayNanos) {
      return new HeapEntry(queue, System.nanoTime(), idleDelayNanos);
    }

    static HeapEntry readyIn(Host queue, long waitNanos, long idleDelayNanos) {
      return new HeapEntry(queue, System.nanoTime() + waitNanos, idleDelayNanos);
    }

    /** The same host, ready after its idle delay, with that delay doubled for next time. */
    HeapEntry idleAgain(long idleMaxNanos) {
      var next = Math.min(Math.max(idleDelayNanos, 1) * 2, idleMaxNanos);
      return readyIn(queue, idleDelayNanos, next);
    }

    @Override
    public long getDelay(TimeUnit unit) {
      return unit.convert(readyAtNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
      return Long.compare(readyAtNanos, ((HeapEntry) other).readyAtNanos);
    }
  }

  /** One URL to fetch, and the host its thread now holds until {@link #complete}. */
  public static final class FetchTask {
    private final Host queue;
    private final DueRecord url;
    private final AtomicBoolean completed = new AtomicBoolean();

    private FetchTask(Host queue, DueRecord url) {
      this.queue = queue;
      this.url = url;
    }

    public String host() {
      return queue.name();
    }

    public int partition() {
      return queue.partition();
    }

    public DueRecord url() {
      return url;
    }

    Host queue() {
      return queue;
    }

    AtomicBoolean completed() {
      return completed;
    }

    @Override
    public String toString() {
      return "FetchTask[%s, %s]".formatted(queue.name(), url.record().getUrl());
    }
  }
}
