package dev.crawler.frontier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.crawler.frontier.proto.FrontierRecord;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;

/** The due index of {@link PartitionStore}: scanning, scheduling and rescheduling. Real RocksDB. */
class DueIndexTest {
  private static final long NOW_MS = 1_700_000_000_000L;
  private static final long MINUTE_MS = 60_000;

  @TempDir Path folder;
  private PartitionStore store;

  @BeforeEach
  void openStore() throws RocksDBException {
    store = PartitionStore.open(folder);
  }

  @AfterEach
  void closeStore() {
    store.close();
  }

  private static FrontierRecord record(long fingerprint, long dueMs) {
    return FrontierRecords.scheduled("http://site1.test/p/" + fingerprint, dueMs);
  }

  private void reopen() throws RocksDBException {
    store.close();
    store = PartitionStore.open(folder);
  }

  private List<Long> dueAt(long nowMs) throws RocksDBException {
    return store.scanDue(nowMs, Integer.MAX_VALUE).stream().map(DueRecord::fingerprint).toList();
  }

  // --- scanDue ---

  @Test
  void scansInDueOrderNotInsertOrder() throws RocksDBException {
    store.insertAll(
        Map.of(
            1L, record(1, NOW_MS - MINUTE_MS),
            2L, record(2, NOW_MS - 3 * MINUTE_MS),
            3L, record(3, NOW_MS - 2 * MINUTE_MS)));

    assertEquals(List.of(2L, 3L, 1L), dueAt(NOW_MS));
  }

  @Test
  void returnsTheRecordWithEachFingerprint() throws RocksDBException {
    store.insertAll(Map.of(7L, record(7, NOW_MS)));

    assertEquals(List.of(new DueRecord(7, record(7, NOW_MS))), store.scanDue(NOW_MS, 10));
  }

  @Test
  void returnsEveryUrlDueAtTheSameMoment() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS), 2L, record(2, NOW_MS)));

    assertEquals(2, dueAt(NOW_MS).size());
  }

  @Test
  void countsAUrlDueExactlyNowAndNotOneDueAMillisecondLater() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS), 2L, record(2, NOW_MS + 1)));

    assertEquals(List.of(1L), dueAt(NOW_MS));
  }

  @Test
  void stopsAtTheLimit() throws RocksDBException {
    store.insertAll(
        Map.of(1L, record(1, NOW_MS - 2), 2L, record(2, NOW_MS - 1), 3L, record(3, NOW_MS)));

    var scanned = store.scanDue(NOW_MS, 2).stream().map(DueRecord::fingerprint).toList();

    assertEquals(List.of(1L, 2L), scanned);
  }

  @Test
  void returnsNothingForALimitOfZero() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));

    assertEquals(List.of(), store.scanDue(NOW_MS, 0));
  }

  @Test
  void rejectsANegativeLimit() {
    assertThrows(IllegalArgumentException.class, () -> store.scanDue(NOW_MS, -1));
  }

  @Test
  void findsNothingDueInAnEmptyStore() throws RocksDBException {
    assertEquals(List.of(), dueAt(Long.MAX_VALUE));
  }

  @Test
  void findsNothingDueBeforeTimeZero() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, 0)));

    assertEquals(List.of(), dueAt(-1));
    assertEquals(List.of(1L), dueAt(0));
  }

  @Test
  void scanningOnlyReads() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));
    store.scanDue(NOW_MS, 10);

    assertEquals(List.of(1L), dueAt(NOW_MS));
  }

  // --- markInProgress and markWaiting ---

  @Test
  void skipsInProgressUrlsWithoutCountingThemTowardTheLimit() throws RocksDBException {
    store.insertAll(
        Map.of(1L, record(1, NOW_MS - 2), 2L, record(2, NOW_MS - 1), 3L, record(3, NOW_MS)));
    store.markInProgress(store.scanDue(NOW_MS, 2));

    var next = store.scanDue(NOW_MS, 1).stream().map(DueRecord::fingerprint).toList();

    assertEquals(List.of(3L), next);
  }

  @Test
  void bringsADroppedUrlBackAtItsOldDueTime() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS - 1), 2L, record(2, NOW_MS)));
    var queued = store.scanDue(NOW_MS, 1);
    store.markInProgress(queued);

    store.markWaiting(queued);

    assertEquals(List.of(1L, 2L), dueAt(NOW_MS));
  }

  @Test
  void movingAnEmptyListWritesNothing() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));

    store.markInProgress(List.of());
    store.markWaiting(List.of());

    assertEquals(List.of(1L), dueAt(NOW_MS));
  }

  @Test
  void makesInProgressUrlsDueAgainAfterARestart() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS - 1), 2L, record(2, NOW_MS)));
    store.markInProgress(store.scanDue(NOW_MS, 1));

    reopen();

    assertEquals(List.of(1L, 2L), dueAt(NOW_MS));
  }

  @Test
  void restartWithNothingInProgressChangesNothing() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS), 2L, record(2, NOW_MS + MINUTE_MS)));

    reopen();

    assertEquals(List.of(1L), dueAt(NOW_MS));
    assertEquals(List.of(1L, 2L), dueAt(NOW_MS + MINUTE_MS));
  }

  // --- update ---

  @Test
  void reschedulesAFetchedUrlAtItsNewDueTime() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));
    store.markInProgress(store.scanDue(NOW_MS, 10));
    var fetched =
        record(1, NOW_MS + MINUTE_MS).toBuilder()
            .setState(FrontierRecord.State.STATE_FETCHED)
            .setLastCrawlMs(NOW_MS)
            .build();

    store.update(1, fetched);

    assertEquals(Optional.of(fetched), store.get(1));
    assertEquals(List.of(), dueAt(NOW_MS));
    assertEquals(List.of(new DueRecord(1, fetched)), store.scanDue(NOW_MS + MINUTE_MS, 10));
  }

  @Test
  void leavesNoInProgressEntryBehindToComeBackAfterARestart() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));
    store.markInProgress(store.scanDue(NOW_MS, 10));
    store.update(1, record(1, NOW_MS + MINUTE_MS));

    reopen();

    assertEquals(List.of(), dueAt(NOW_MS));
    assertEquals(List.of(1L), dueAt(NOW_MS + MINUTE_MS));
  }

  @Test
  void keepsOneEntryWhenTheDueTimeIsUnchanged() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));
    store.markInProgress(store.scanDue(NOW_MS, 10));

    store.update(1, record(1, NOW_MS));

    assertEquals(List.of(1L), dueAt(NOW_MS));
  }

  @Test
  void movesAWaitingEntryToo() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));

    store.update(1, record(1, NOW_MS + MINUTE_MS));

    assertEquals(List.of(), dueAt(NOW_MS));
    assertEquals(List.of(1L), dueAt(NOW_MS + MINUTE_MS));
  }

  @Test
  void rejectsUpdatingAUrlThatIsNotStored() {
    assertThrows(IllegalArgumentException.class, () -> store.update(1, record(1, NOW_MS)));
  }

  @Test
  void rejectsANegativeDueTimeAndWritesNothing() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS)));
    var negative = record(1, NOW_MS).toBuilder().setNextDueMs(-1).build();

    assertThrows(IllegalArgumentException.class, () -> store.update(1, negative));
    assertEquals(Optional.of(record(1, NOW_MS)), store.get(1));
    assertEquals(List.of(1L), dueAt(NOW_MS));
  }

  // --- scanDue with a filter and an examine limit ---

  private List<Long> scan(int limit, int maxExamined, Predicate<DueRecord> accept)
      throws RocksDBException {
    return store.scanDue(NOW_MS, limit, maxExamined, accept).stream()
        .map(DueRecord::fingerprint)
        .toList();
  }

  /** Inserts URLs 1..count, due one millisecond apart, so the index order is 1, 2, 3, ... */
  private void insertInOrder(int count) throws RocksDBException {
    store.insertAll(
        LongStream.rangeClosed(1, count)
            .boxed()
            .collect(Collectors.toMap(fp -> fp, fp -> record(fp, NOW_MS - count + fp))));
  }

  @Test
  void skipsRejectedUrlsWithoutCountingThemTowardTheLimit() throws RocksDBException {
    insertInOrder(3);

    assertEquals(List.of(3L), scan(1, 10, entry -> entry.fingerprint() == 3));
  }

  @Test
  void stopsAfterExaminingTheMaximumEvenWhenNothingWasAccepted() throws RocksDBException {
    insertInOrder(5);

    assertEquals(List.of(), scan(10, 3, entry -> entry.fingerprint() == 5));
    assertEquals(List.of(5L), scan(10, 5, entry -> entry.fingerprint() == 5));
  }

  @Test
  void countsAcceptedUrlsAsExaminedToo() throws RocksDBException {
    insertInOrder(5);

    assertEquals(List.of(1L, 2L), scan(10, 2, entry -> true));
  }

  @Test
  void examinesNothingWhenTheMaximumIsZero() throws RocksDBException {
    insertInOrder(3);

    assertEquals(List.of(), scan(10, 0, entry -> true));
  }

  @Test
  void returnsNothingForALimitOfZeroWithAFilter() throws RocksDBException {
    insertInOrder(3);

    assertEquals(List.of(), scan(0, 10, entry -> true));
  }

  @Test
  void rejectsANegativeMaximumOrAMissingFilter() {
    assertThrows(IllegalArgumentException.class, () -> scan(1, -1, entry -> true));
    assertThrows(NullPointerException.class, () -> store.scanDue(NOW_MS, 1, 1, null));
  }

  @Test
  void givesTheFilterTheRecordSoItCanJudgeByUrl() throws RocksDBException {
    store.insertAll(
        Map.of(
            1L,
            FrontierRecords.scheduled("http://full.test/a", NOW_MS - 1),
            2L,
            FrontierRecords.scheduled("http://open.test/b", NOW_MS)));

    var scanned = scan(10, 10, entry -> !entry.record().getUrl().contains("full.test"));

    assertEquals(List.of(2L), scanned);
  }

  @Test
  void neverExaminesUrlsThatAreNotDueYet() throws RocksDBException {
    store.insertAll(Map.of(1L, record(1, NOW_MS), 2L, record(2, NOW_MS + 1)));
    var seen = new ArrayList<Long>();

    scan(
        10,
        10,
        entry -> {
          seen.add(entry.fingerprint());
          return true;
        });

    assertEquals(List.of(1L), seen);
  }

  @Test
  void skipsInProgressUrlsWithAFilterToo() throws RocksDBException {
    insertInOrder(3);
    store.markInProgress(store.scanDue(NOW_MS, 1));

    assertEquals(List.of(2L, 3L), scan(10, 10, entry -> true));
  }

  /** More entries than one internal chunk, with most rejected: order and limit still hold. */
  @Test
  void keepsDueOrderAcrossManyChunks() throws RocksDBException {
    insertInOrder(1_000);

    var even = scan(300, 1_000, entry -> entry.fingerprint() % 2 == 0);

    assertEquals(LongStream.rangeClosed(1, 300).map(i -> i * 2).boxed().toList(), even);
  }

  @Test
  void theShortFormIsTheFilterFormAcceptingEverything() throws RocksDBException {
    insertInOrder(5);

    assertEquals(
        store.scanDue(NOW_MS, 3), store.scanDue(NOW_MS, 3, Integer.MAX_VALUE, entry -> true));
  }
}
