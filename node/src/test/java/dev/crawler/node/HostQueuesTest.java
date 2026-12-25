package dev.crawler.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.crawler.frontier.DueRecord;
import dev.crawler.frontier.FrontierRecords;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Uses short real delays: {@link java.util.concurrent.DelayQueue} measures time itself. */
class HostQueuesTest {
  private static final Duration DELAY = Duration.ofMillis(100);
  private static final Duration IDLE_MAX = Duration.ofMillis(400);
  private static final Duration SHORT = Duration.ofMillis(30);
  private static final long NOW_MS = 1_700_000_000_000L;

  private final AtomicLong fingerprints = new AtomicLong();
  private final HostQueues queues = new HostQueues(300, DELAY, IDLE_MAX);

  private DueRecord url(String host) {
    var fp = fingerprints.incrementAndGet();
    return new DueRecord(fp, FrontierRecords.scheduled("http://%s/%d".formatted(host, fp), NOW_MS));
  }

  private HostQueues.FetchTask takeSoon() throws InterruptedException {
    return queues.poll(Duration.ofSeconds(2)).orElseThrow();
  }

  @Test
  void handsOutAQueuedUrlWithItsHostAndPartition() throws InterruptedException {
    var url = url("a.test");
    queues.offer(3, "a.test", url);

    var task = takeSoon();

    assertEquals("a.test", task.host());
    assertEquals(3, task.partition());
    assertEquals(url, task.url());
  }

  @Test
  void handsOutAHostsUrlsInTheOrderTheyWereQueued() throws InterruptedException {
    var first = url("a.test");
    var second = url("a.test");
    queues.offer(0, "a.test", first);
    queues.offer(0, "a.test", second);

    var task = takeSoon();
    queues.complete(task);

    assertEquals(first, task.url());
    assertEquals(second, takeSoon().url());
  }

  @Test
  void neverHandsOutAHostThatIsHeld() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    queues.offer(0, "a.test", url("a.test"));
    takeSoon();

    assertEquals(Optional.empty(), queues.poll(DELAY.multipliedBy(2)));
  }

  @Test
  void waitsTheDelayBetweenTwoFetchesOfAHost() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    queues.offer(0, "a.test", url("a.test"));
    queues.complete(takeSoon());
    var completedAt = System.nanoTime();

    takeSoon();

    assertTrue(
        System.nanoTime() - completedAt >= DELAY.toNanos() - TimeUnit.MILLISECONDS.toNanos(5));
  }

  @Test
  void servesAnotherHostWhileTheFirstWaitsItsDelay() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    queues.offer(0, "a.test", url("a.test"));
    queues.complete(takeSoon());
    queues.offer(0, "b.test", url("b.test"));

    assertEquals("b.test", queues.poll(SHORT).orElseThrow().host());
  }

  @Test
  void rejectsUrlsBeyondAHostsCapacity() {
    var small = new HostQueues(2, DELAY, IDLE_MAX);

    assertTrue(small.offer(0, "a.test", url("a.test")));
    assertTrue(small.offer(0, "a.test", url("a.test")));
    assertTrue(small.isFull("a.test"));
    assertFalse(small.offer(0, "a.test", url("a.test")));
    assertFalse(small.isFull("b.test"));
  }

  @Test
  void hasRoomAgainOnceAUrlIsTaken() throws InterruptedException {
    var small = new HostQueues(1, DELAY, IDLE_MAX);
    small.offer(0, "a.test", url("a.test"));

    small.poll(Duration.ofSeconds(2)).orElseThrow();

    assertFalse(small.isFull("a.test"));
    assertTrue(small.offer(0, "a.test", url("a.test")));
  }

  @Test
  void findsNothingWhenEmpty() throws InterruptedException {
    assertEquals(Optional.empty(), queues.poll(SHORT));
    assertFalse(queues.isFull("a.test"));
  }

  @Test
  void keepsAnIdleHostInTheHeap() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    queues.complete(takeSoon());

    assertEquals(Optional.empty(), queues.poll(DELAY.multipliedBy(2)));
    assertEquals(1, queues.heapSize());
  }

  @Test
  void servesAUrlQueuedForAnIdleHostWithinTheIdleMaximum() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    queues.complete(takeSoon());
    queues.poll(IDLE_MAX); // lets the idle host back off
    queues.offer(0, "a.test", url("a.test"));

    assertTrue(queues.poll(IDLE_MAX.plus(DELAY)).isPresent());
  }

  @Test
  void doublesTheIdleDelayUpToTheMaximum() {
    var host = new HostQueues.Host("a.test", 0, new java.util.concurrent.LinkedBlockingQueue<>(1));
    var entry = HostQueues.HeapEntry.readyNow(host, 100);

    var delays = new ArrayList<Long>();
    for (var i = 0; i < 5; i++) {
      entry = entry.idleAgain(500);
      delays.add(entry.idleDelayNanos());
    }

    assertEquals(List.of(200L, 400L, 500L, 500L, 500L), delays);
  }

  @Test
  void givesANewHostOneHeapEntryEvenWhenOfferedFromManyThreads() throws InterruptedException {
    var start = new CountDownLatch(1);
    try (var executor = Executors.newFixedThreadPool(8)) {
      for (var i = 0; i < 8; i++) {
        executor.execute(() -> {
          try {
            start.await();
            queues.offer(0, "a.test", url("a.test"));
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
      }
      start.countDown();
    }

    assertEquals(1, queues.hostCount());
    assertEquals(1, queues.heapSize());
  }

  @Test
  void dropsOnlyTheRevokedPartitionsHosts() throws InterruptedException {
    queues.offer(1, "a.test", url("a.test"));
    queues.offer(2, "b.test", url("b.test"));

    queues.dropPartition(1);

    assertEquals("b.test", takeSoon().host());
    assertEquals(Optional.empty(), queues.poll(SHORT));
    assertEquals(1, queues.hostCount());
  }

  @Test
  void doesNotPutBackAHostDroppedWhileItWasHeld() throws InterruptedException {
    queues.offer(1, "a.test", url("a.test"));
    var task = takeSoon();
    queues.dropPartition(1);

    queues.complete(task);

    assertEquals(0, queues.heapSize());
  }

  @Test
  void removesTheDroppedPartitionsHeapEntriesAtOnce() {
    queues.offer(1, "a.test", url("a.test"));
    queues.offer(2, "b.test", url("b.test"));

    queues.dropPartition(1);

    assertEquals(1, queues.heapSize());
  }

  /**
   * A fetch held across a drop and the partition coming back must not put the old host back: the
   * new host already has its own entry, and two entries would let two threads fetch it at once.
   */
  @Test
  void doesNotPutBackAHostHeldAcrossItsPartitionComingBack() throws InterruptedException {
    queues.offer(1, "a.test", url("a.test"));
    var held = takeSoon();
    queues.dropPartition(1);
    queues.offer(1, "a.test", url("a.test"));

    queues.complete(held);

    assertEquals(1, queues.heapSize());
    takeSoon();
    assertEquals(Optional.empty(), queues.poll(DELAY.multipliedBy(2)));
  }

  @Test
  void refusesToCompleteATaskTwice() throws InterruptedException {
    queues.offer(0, "a.test", url("a.test"));
    var task = takeSoon();
    queues.complete(task);

    assertThrows(IllegalStateException.class, () -> queues.complete(task));
    assertEquals(1, queues.heapSize());
  }

  /** Many threads, many hosts, no delay: every URL is handed out once, never two per host. */
  @Test
  void neverLetsTwoThreadsHoldOneHostUnderLoad() throws InterruptedException {
    var fast = new HostQueues(300, Duration.ZERO, Duration.ofMillis(5));
    var hosts = List.of("a.test", "b.test", "c.test", "d.test");
    var total = 0;
    for (var host : hosts) {
      for (var i = 0; i < 50; i++) {
        fast.offer(0, host, url(host));
        total++;
      }
    }
    Map<String, AtomicInteger> holders = new ConcurrentHashMap<>();
    hosts.forEach(host -> holders.put(host, new AtomicInteger()));
    var handedOut = new AtomicInteger();
    var overlap = new AtomicBoolean();
    var expected = total;

    try (var executor = Executors.newFixedThreadPool(8)) {
      for (var t = 0; t < 8; t++) {
        executor.execute(() -> {
          try {
            while (handedOut.get() < expected) {
              var task = fast.poll(Duration.ofMillis(50));
              if (task.isEmpty()) {
                continue;
              }
              var holder = holders.get(task.get().host());
              if (holder.incrementAndGet() > 1) {
                overlap.set(true);
              }
              Thread.sleep(1);
              holder.decrementAndGet();
              handedOut.incrementAndGet();
              fast.complete(task.get());
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
      }
    }

    assertFalse(overlap.get());
    assertEquals(total, handedOut.get());
  }

  @ParameterizedTest
  @CsvSource({"0, 100, 400", "-1, 100, 400", "1, -1, 400", "1, 100, 50", "1, 0, 0"})
  void rejectsInvalidSettings(int capacity, long delayMs, long idleMaxMs) {
    assertThrows(
        IllegalArgumentException.class,
        () -> new HostQueues(capacity, Duration.ofMillis(delayMs), Duration.ofMillis(idleMaxMs)));
  }

  @Test
  void acceptsZeroDelay() throws InterruptedException {
    var fast = new HostQueues(1, Duration.ZERO, Duration.ofMillis(5));
    fast.offer(0, "a.test", url("a.test"));

    assertTrue(fast.poll(SHORT).isPresent());
  }
}
