package dev.crawler.frontier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.crawler.frontier.proto.FrontierRecord;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
}
