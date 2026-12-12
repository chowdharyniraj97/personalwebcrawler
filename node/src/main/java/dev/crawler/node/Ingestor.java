package dev.crawler.node;

import com.google.protobuf.InvalidProtocolBufferException;
import dev.crawler.frontier.FrontierRecords;
import dev.crawler.frontier.FrontierStores;
import dev.crawler.frontier.proto.FrontierRecord;
import dev.crawler.urlcore.Fingerprint;
import dev.crawler.urlcore.UrlNormalizer;
import dev.crawler.urlcore.proto.DiscoveredUrl;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;
import org.springframework.kafka.core.KafkaTemplate;

/**
 * Turns one partition's batch of discovered URLs into frontier records.
 *
 * <ol>
 *   <li>Decode each {@link DiscoveredUrl}, normalize its URL and take its fingerprint. Undecodable
 *       messages and invalid URLs are skipped; a URL repeated in the batch is kept once.
 *   <li>Ask the partition's store which fingerprints are new, in one lookup. The rest are dropped.
 *   <li>Send each new record to the changelog, on the same partition number, keyed by fingerprint,
 *       and wait until the broker confirms every one.
 *   <li>Write the new records to the store in one batch.
 * </ol>
 *
 * <p>The caller commits the input offsets only after this returns. A crash at any point replays the
 * batch, which is safe: URLs already stored are dropped in step 2, and URLs only in the changelog
 * are sent again and inserted, the compacted changelog keeping one message per key.
 *
 * <p>Called by the consumer thread that owns the partition, which is its store's only writer. One
 * instance serves every consumer thread: the template is thread-safe and nothing else is kept.
 */
@Slf4j
@RequiredArgsConstructor
public class Ingestor {
  private final KafkaTemplate<byte[], byte[]> changelog;
  private final String changelogTopic;
  private final FrontierStores stores;
  private final Clock clock;

  /**
   * Totals for one batch.
   *
   * @param received messages in the batch
   * @param skipped messages that could not be decoded or held an invalid URL
   * @param inserted new URLs written to the changelog and the store
   */
  public record Result(int received, int skipped, int inserted) {}

  /**
   * Ingests one partition's records, which must be open in the stores.
   *
   * @throws ExecutionException if the changelog did not accept a record; nothing was written to the
   *     store
   * @throws InterruptedException if interrupted while waiting for the changelog
   * @throws RocksDBException if the store failed
   */
  public Result ingest(int partition, List<ConsumerRecord<String, byte[]>> records)
      throws ExecutionException, InterruptedException, RocksDBException {
    var urls = new LinkedHashMap<Long, String>();
    var skipped = 0;
    for (var message : records) {
      var url = decode(message).flatMap(UrlNormalizer::normalize);
      if (url.isEmpty()) {
        skipped++;
        continue;
      }
      urls.putIfAbsent(Fingerprint.of(url.get()), url.get());
    }

    var store = stores.get(partition);
    var absent = store.findAbsent(urls.keySet());
    var now = clock.millis();
    var newRecords = new LinkedHashMap<Long, FrontierRecord>();
    urls.forEach((fingerprint, url) -> {
      if (absent.contains(fingerprint)) {
        newRecords.put(fingerprint, FrontierRecords.scheduled(url, now));
      }
    });

    sendToChangelog(partition, newRecords);
    store.insertAll(newRecords);
    return new Result(records.size(), skipped, newRecords.size());
  }

  /** Sends every record, then waits for all of them, so the sends travel together in batches. */
  private void sendToChangelog(int partition, Map<Long, FrontierRecord> newRecords)
      throws ExecutionException, InterruptedException {
    var pending =
        newRecords.entrySet().stream()
            .map(entry ->
                changelog.send(
                    changelogTopic,
                    partition,
                    ByteBuffer.allocate(Long.BYTES).putLong(entry.getKey()).array(),
                    entry.getValue().toByteArray()))
            .toArray(CompletableFuture<?>[]::new);
    CompletableFuture.allOf(pending).get();
  }

  private static Optional<String> decode(ConsumerRecord<String, byte[]> message) {
    if (message.value() == null) {
      log.warn(
          "Skipping empty message at {}-{}@{}",
          message.topic(),
          message.partition(),
          message.offset());
      return Optional.empty();
    }
    try {
      return Optional.of(DiscoveredUrl.parseFrom(message.value()).getUrl());
    } catch (InvalidProtocolBufferException e) {
      log.warn(
          "Skipping undecodable message at {}-{}@{}",
          message.topic(),
          message.partition(),
          message.offset(),
          e);
      return Optional.empty();
    }
  }
}
