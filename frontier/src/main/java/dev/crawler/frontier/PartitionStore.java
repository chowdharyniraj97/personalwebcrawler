package dev.crawler.frontier;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.crawler.frontier.proto.FrontierRecord;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Cache;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteBufferManager;
import org.rocksdb.WriteOptions;

/**
 * The frontier of one Kafka partition: one RocksDB database in its own folder, with two column
 * families.
 *
 * <ul>
 *   <li>{@code records}: fingerprint → {@link FrontierRecord}. The table.
 *   <li>{@code due}: status + next due time + fingerprint → nothing. An index, so the scheduler can
 *       read URLs in the order they fall due.
 * </ul>
 *
 * <p><b>Due index:</b> the status byte comes first, so all WAITING entries sort together in due
 * order, followed by all IN_PROGRESS ones. The scheduler scans only WAITING entries ({@link
 * #scanDue}), then moves what it queued to IN_PROGRESS ({@link #markInProgress}), so the next scan
 * neither returns those URLs again nor has to step over them. A finished fetch writes the new
 * record and puts its entry back to WAITING at the new due time ({@link #update}). Opening a store
 * moves every IN_PROGRESS entry back to WAITING: after a crash, whatever was queued or being
 * fetched is due again. The index lives only here; the changelog carries records, and a restore
 * rebuilds the index with everything WAITING.
 *
 * <p>Ingest works in batches and in two steps, so the changelog can be confirmed in between: {@link
 * #findAbsent} says which URLs are new, the caller sends those to the changelog and waits, then
 * {@link #insertAll} writes them. Every write of a record and its index entries is one {@link
 * WriteBatch}, so after a crash a record never lacks its index entry.
 *
 * <p><b>Threading:</b> there is no lock. Each fingerprint is handled by one thread at a time:
 *
 * <ul>
 *   <li>{@link #findAbsent} and {@link #insertAll}: the partition's one ingest thread, so nothing
 *       can insert between the two calls. They only touch fingerprints not stored yet.
 *   <li>{@link #scanDue}, {@link #markInProgress} and {@link #markWaiting}: the scheduler thread.
 *       They only touch WAITING URLs, or URLs it queued and that were dropped before fetching.
 *   <li>{@link #update}: the thread that fetched the URL, which holds it while IN_PROGRESS.
 *   <li>{@link #get}: any thread.
 * </ul>
 *
 * <p>Use platform threads: RocksDB is native code, and a virtual thread inside a native call stays
 * pinned to its carrier thread.
 */
public final class PartitionStore implements AutoCloseable {
  private static final byte[] RECORDS = "records".getBytes(StandardCharsets.UTF_8);
  private static final byte[] DUE = "due".getBytes(StandardCharsets.UTF_8);
  private static final byte[] EMPTY = new byte[0];

  /** Due index status: waiting to be scheduled. */
  private static final byte WAITING = 0;

  /** Due index status: queued by the scheduler or being fetched. */
  private static final byte IN_PROGRESS = 1;

  /** Index entries a scan reads before loading their records in one multiGet. */
  private static final int SCAN_CHUNK = 256;

  static {
    RocksDB.loadLibrary();
  }

  private final RocksDB db;
  private final List<ColumnFamilyHandle> handles;
  private final ColumnFamilyHandle records;
  private final ColumnFamilyHandle due;
  private final DBOptions dbOptions;
  private final ColumnFamilyOptions familyOptions;
  private final WriteOptions writeOptions = new WriteOptions();

  private PartitionStore(
      RocksDB db,
      List<ColumnFamilyHandle> handles,
      DBOptions dbOptions,
      ColumnFamilyOptions familyOptions) {
    this.db = db;
    this.handles = List.copyOf(handles);
    this.records = handles.get(1);
    this.due = handles.get(2);
    this.dbOptions = dbOptions;
    this.familyOptions = familyOptions;
  }

  /**
   * Opens the store in {@code directory}, creating it if needed, with RocksDB's default memory
   * settings: its own block cache and memtables. The parent directory must exist. Every URL left
   * IN_PROGRESS by an earlier run becomes WAITING again.
   *
   * @throws RocksDBException if the store cannot be opened, for example because it is already open
   */
  public static PartitionStore open(Path directory) throws RocksDBException {
    return open(directory, new DBOptions(), new ColumnFamilyOptions());
  }

  /**
   * Opens the store like {@link #open(Path)}, but using memory shared with other stores: reads are
   * cached in {@code cache}, and {@code writeBufferManager} caps the memtables of every store that
   * shares it. Both must stay open until every store using them is closed.
   */
  static PartitionStore open(Path directory, Cache cache, WriteBufferManager writeBufferManager)
      throws RocksDBException {
    return open(
        directory,
        new DBOptions().setWriteBufferManager(writeBufferManager),
        new ColumnFamilyOptions()
            .setTableFormatConfig(new BlockBasedTableConfig().setBlockCache(cache)));
  }

  private static PartitionStore open(
      Path directory, DBOptions dbOptions, ColumnFamilyOptions familyOptions)
      throws RocksDBException {
    dbOptions.setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
    // Every RocksDB database has a "default" family, which must be listed even though it is unused.
    var families =
        List.of(
            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions),
            new ColumnFamilyDescriptor(RECORDS, familyOptions),
            new ColumnFamilyDescriptor(DUE, familyOptions));
    var handles = new ArrayList<ColumnFamilyHandle>();

    PartitionStore store;
    try {
      store =
          new PartitionStore(
              RocksDB.open(dbOptions, directory.toString(), families, handles),
              handles,
              dbOptions,
              familyOptions);
    } catch (RocksDBException e) {
      familyOptions.close();
      dbOptions.close();
      throw e;
    }
    try {
      store.requeueInProgress();
    } catch (RocksDBException e) {
      store.close();
      throw e;
    }
    return store;
  }

  /**
   * Returns the fingerprints that are not stored yet, looked up in one call. Repeats in the input
   * are checked once.
   */
  public Set<Long> findAbsent(Collection<Long> fingerprints) throws RocksDBException {
    var unique = List.copyOf(new LinkedHashSet<>(fingerprints));
    if (unique.isEmpty()) {
      return Set.of();
    }
    var values = multiGetRecords(unique);

    return IntStream.range(0, unique.size())
        .filter(i -> values.get(i) == null)
        .mapToObj(unique::get)
        .collect(Collectors.toUnmodifiableSet());
  }

  /**
   * Writes every record and its WAITING index entry, all or nothing, in one write.
   *
   * <p>Records are written as given, without checking what is stored. Pass only fingerprints that
   * {@link #findAbsent} returned, or records restored into an empty store: overwriting a record
   * with a different due time would leave its old index entry behind. To change a stored record,
   * use {@link #update}.
   *
   * @throws IllegalArgumentException if any record's next due time is negative, which would sort
   *     after every positive time in the index; nothing is written
   */
  public void insertAll(Map<Long, FrontierRecord> recordsByFingerprint) throws RocksDBException {
    recordsByFingerprint.values().forEach(PartitionStore::validate);
    if (recordsByFingerprint.isEmpty()) {
      return;
    }

    try (var batch = new WriteBatch()) {
      for (var entry : recordsByFingerprint.entrySet()) {
        var fingerprint = entry.getKey();
        var record = entry.getValue();
        batch.put(records, recordKey(fingerprint), record.toByteArray());
        batch.put(due, dueKey(WAITING, record.getNextDueMs(), fingerprint), EMPTY);
      }
      db.write(writeOptions, batch);
    }
  }

  /**
   * Returns up to {@code limit} WAITING URLs due at or before {@code nowMs}, earliest first. Only
   * reads: the same URLs come back on the next scan until {@link #markInProgress} moves them.
   *
   * @throws IllegalArgumentException if {@code limit} is negative
   * @throws IllegalStateException if an index entry has no valid record, which atomic writes rule
   *     out unless the files are damaged
   */
  public List<DueRecord> scanDue(long nowMs, int limit) throws RocksDBException {
    return scanDue(nowMs, limit, limit, entry -> true);
  }

  /**
   * Like {@link #scanDue(long, int)}, but returns only URLs that {@code accept} lets through, and
   * reads at most {@code maxExamined} index entries, accepted or not. Rejected URLs do not count
   * toward {@code limit}, so URLs the caller cannot use, such as those of a host whose queue is
   * full, do not hide the ones behind them; and {@code maxExamined} bounds the work when most are
   * rejected.
   *
   * @throws IllegalArgumentException if {@code limit} or {@code maxExamined} is negative
   * @throws IllegalStateException if an index entry has no valid record
   */
  public List<DueRecord> scanDue(
      long nowMs, int limit, int maxExamined, Predicate<DueRecord> accept) throws RocksDBException {
    if (limit < 0 || maxExamined < 0) {
      throw new IllegalArgumentException(
          "limit and maxExamined must not be negative: %d, %d".formatted(limit, maxExamined));
    }
    Objects.requireNonNull(accept, "accept");
    var accepted = new ArrayList<DueRecord>();
    var examined = 0;
    try (var iterator = db.newIterator(due)) {
      iterator.seek(new byte[] {WAITING});
      while (accepted.size() < limit && examined < maxExamined) {
        var chunkSize =
            Math.min(SCAN_CHUNK, Math.min(maxExamined - examined, limit - accepted.size()));
        var fingerprints = nextDue(iterator, nowMs, chunkSize);
        if (fingerprints.isEmpty()) {
          break;
        }
        examined += fingerprints.size();
        var values = multiGetRecords(fingerprints);
        for (var i = 0; i < fingerprints.size() && accepted.size() < limit; i++) {
          var entry = new DueRecord(fingerprints.get(i), parse(values.get(i), fingerprints.get(i)));
          if (accept.test(entry)) {
            accepted.add(entry);
          }
        }
      }
      iterator.status();
    }
    return List.copyOf(accepted);
  }

  /**
   * Reads up to {@code max} fingerprints from where the iterator stands, stopping at the first
   * entry that is not WAITING or not yet due, and leaves the iterator after the last one read.
   */
  private static List<Long> nextDue(RocksIterator iterator, long nowMs, int max) {
    var fingerprints = new ArrayList<Long>(max);
    for (; iterator.isValid() && fingerprints.size() < max; iterator.next()) {
      var key = ByteBuffer.wrap(iterator.key());
      if (key.get() != WAITING || key.getLong() > nowMs) {
        break; // past the WAITING entries, or not due yet
      }
      fingerprints.add(key.getLong());
    }
    return fingerprints;
  }

  /**
   * Moves URLs from WAITING to IN_PROGRESS in one write, after the scheduler has queued them. Pass
   * only entries that {@link #scanDue} returned.
   */
  public void markInProgress(Collection<DueRecord> queued) throws RocksDBException {
    move(queued, WAITING, IN_PROGRESS);
  }

  /**
   * Moves URLs from IN_PROGRESS back to WAITING at their old due time, in one write, for URLs the
   * scheduler dropped without fetching. Pass the entries as {@link #scanDue} returned them.
   */
  public void markWaiting(Collection<DueRecord> dropped) throws RocksDBException {
    move(dropped, IN_PROGRESS, WAITING);
  }

  /**
   * Replaces a stored record after a fetch, and puts its index entry back to WAITING at the new due
   * time, all in one write. The old entry is removed whatever its status.
   *
   * @throws IllegalArgumentException if no record is stored for {@code fingerprint}, or the new
   *     record's next due time is negative; nothing is written
   */
  public void update(long fingerprint, FrontierRecord newRecord) throws RocksDBException {
    validate(newRecord);
    var oldDueMs =
        get(fingerprint)
            .orElseThrow(() ->
                new IllegalArgumentException(
                    "No record for fingerprint %016x".formatted(fingerprint)))
            .getNextDueMs();

    try (var batch = new WriteBatch()) {
      // Deletes first: if the due time is unchanged, the put below restores the WAITING entry.
      batch.delete(due, dueKey(WAITING, oldDueMs, fingerprint));
      batch.delete(due, dueKey(IN_PROGRESS, oldDueMs, fingerprint));
      batch.put(records, recordKey(fingerprint), newRecord.toByteArray());
      batch.put(due, dueKey(WAITING, newRecord.getNextDueMs(), fingerprint), EMPTY);
      db.write(writeOptions, batch);
    }
  }

  /**
   * Returns the record for a fingerprint, if present.
   *
   * @throws IllegalStateException if the stored bytes are not a valid record
   */
  public Optional<FrontierRecord> get(long fingerprint) throws RocksDBException {
    var bytes = db.get(records, recordKey(fingerprint));
    return bytes == null ? Optional.empty() : Optional.of(parse(bytes, fingerprint));
  }

  /**
   * Closes the database and frees its native memory. Everything written is already in the
   * write-ahead log. Column family handles close before the database, and options after it.
   */
  @Override
  public void close() {
    handles.forEach(ColumnFamilyHandle::close);
    db.close();
    writeOptions.close();
    familyOptions.close();
    dbOptions.close();
  }

  /** Moves every IN_PROGRESS entry back to WAITING, keeping its due time, in one write. */
  private void requeueInProgress() throws RocksDBException {
    try (var iterator = db.newIterator(due);
        var batch = new WriteBatch()) {
      for (iterator.seek(new byte[] {IN_PROGRESS}); iterator.isValid(); iterator.next()) {
        var key = iterator.key();
        if (key[0] != IN_PROGRESS) {
          break;
        }
        var waiting = key.clone();
        waiting[0] = WAITING;
        batch.delete(due, key);
        batch.put(due, waiting, EMPTY);
      }
      iterator.status();
      if (batch.count() > 0) {
        db.write(writeOptions, batch);
      }
    }
  }

  private void move(Collection<DueRecord> entries, byte from, byte to) throws RocksDBException {
    if (entries.isEmpty()) {
      return;
    }
    try (var batch = new WriteBatch()) {
      for (var entry : entries) {
        var dueMs = entry.record().getNextDueMs();
        batch.delete(due, dueKey(from, dueMs, entry.fingerprint()));
        batch.put(due, dueKey(to, dueMs, entry.fingerprint()), EMPTY);
      }
      db.write(writeOptions, batch);
    }
  }

  private List<byte[]> multiGetRecords(List<Long> fingerprints) throws RocksDBException {
    var keys = fingerprints.stream().map(PartitionStore::recordKey).toList();
    return db.multiGetAsList(Collections.nCopies(keys.size(), records), keys);
  }

  private static FrontierRecord parse(byte[] bytes, long fingerprint) {
    if (bytes == null) {
      throw new IllegalStateException(
          "Due index points to a missing record: %016x".formatted(fingerprint));
    }
    try {
      return FrontierRecord.parseFrom(bytes);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(
          "Corrupt record for fingerprint %016x".formatted(fingerprint), e);
    }
  }

  private static void validate(FrontierRecord record) {
    Objects.requireNonNull(record, "record");
    if (record.getNextDueMs() < 0) {
      throw new IllegalArgumentException(
          "nextDueMs must not be negative: %d".formatted(record.getNextDueMs()));
    }
  }

  private static byte[] recordKey(long fingerprint) {
    return ByteBuffer.allocate(Long.BYTES).putLong(fingerprint).array();
  }

  /**
   * Status first, so each status's entries sit together; then time, so they sort by due time; then
   * the fingerprint, which makes keys unique and points back to the record. Big-endian numbers sort
   * like the numbers themselves, as long as they are not negative.
   */
  private static byte[] dueKey(byte status, long nextDueMs, long fingerprint) {
    return ByteBuffer.allocate(1 + 2 * Long.BYTES)
        .put(status)
        .putLong(nextDueMs)
        .putLong(fingerprint)
        .array();
  }
}
