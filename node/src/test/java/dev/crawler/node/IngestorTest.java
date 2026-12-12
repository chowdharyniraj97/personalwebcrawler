package dev.crawler.node;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.crawler.frontier.FrontierRecords;
import dev.crawler.frontier.FrontierStores;
import dev.crawler.frontier.proto.FrontierRecord;
import dev.crawler.urlcore.Fingerprint;
import dev.crawler.urlcore.proto.DiscoveredUrl;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.rocksdb.RocksDBException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.mock.MockProducerFactory;

/** Real RocksDB, with Kafka's mock producer standing in for the changelog. */
class IngestorTest {
  private static final int PARTITION = 3;
  private static final long NOW_MS = 1_700_000_000_000L;
  private static final String URL = "http://site1.test/a";

  @TempDir Path folder;
  private FrontierStores stores;
  private final AtomicLong offsets = new AtomicLong();
  private final MockProducer<byte[], byte[]> producer = new OpenProducer();
  private final KafkaTemplate<byte[], byte[]> template = template(producer);

  @BeforeEach
  void openStore() throws IOException, RocksDBException {
    stores = FrontierStores.create(folder, 16L << 20, 8L << 20);
    stores.open(PARTITION);
  }

  @AfterEach
  void closeStores() {
    stores.close();
  }

  private static KafkaTemplate<byte[], byte[]> template(MockProducer<byte[], byte[]> producer) {
    return new KafkaTemplate<>(new MockProducerFactory<>(() -> producer));
  }

  private Ingestor ingestor(KafkaTemplate<byte[], byte[]> changelog, long nowMs) {
    return new Ingestor(
        changelog,
        Topics.CHANGELOG,
        stores,
        Clock.fixed(Instant.ofEpochMilli(nowMs), ZoneOffset.UTC));
  }

  private Ingestor ingestor() {
    return ingestor(template, NOW_MS);
  }

  private ConsumerRecord<String, byte[]> message(byte[] value) {
    return new ConsumerRecord<>(Topics.INCOMING, PARTITION, offsets.getAndIncrement(), "k", value);
  }

  private ConsumerRecord<String, byte[]> message(String url) {
    return message(DiscoveredUrl.newBuilder().setUrl(url).build().toByteArray());
  }

  private Optional<FrontierRecord> stored(String url) throws RocksDBException {
    return stores.get(PARTITION).get(Fingerprint.of(url));
  }

  @Test
  void storesANewUrlAsScheduledAndDueNow() throws Exception {
    var result = ingestor().ingest(PARTITION, List.of(message(URL)));

    assertEquals(new Ingestor.Result(1, 0, 1), result);
    assertEquals(Optional.of(FrontierRecords.scheduled(URL, NOW_MS)), stored(URL));
  }

  @Test
  void sendsEachNewUrlToTheSamePartitionKeyedByFingerprintWithTheStoredBytes() throws Exception {
    ingestor().ingest(PARTITION, List.of(message(URL)));

    var sent = producer.history().getFirst();
    assertEquals(1, producer.history().size());
    assertEquals(Topics.CHANGELOG, sent.topic());
    assertEquals(PARTITION, sent.partition());
    assertArrayEquals(
        ByteBuffer.allocate(Long.BYTES).putLong(Fingerprint.of(URL)).array(), sent.key());
    assertArrayEquals(stored(URL).orElseThrow().toByteArray(), sent.value());
  }

  @Test
  void dropsUrlsAlreadyStored() throws Exception {
    ingestor().ingest(PARTITION, List.of(message(URL)));

    var result =
        ingestor().ingest(PARTITION, List.of(message(URL), message("http://site1.test/b")));

    assertEquals(new Ingestor.Result(2, 0, 1), result);
    assertEquals(2, producer.history().size());
  }

  /** The ticket's idempotency test: a replay after a crash must change nothing. */
  @Test
  void replayingABatchChangesNothing() throws Exception {
    var batch = List.of(message(URL), message("http://site1.test/b"));
    ingestor(template, NOW_MS).ingest(PARTITION, batch);

    var replay = ingestor(template, NOW_MS + 60_000).ingest(PARTITION, batch);

    assertEquals(new Ingestor.Result(2, 0, 0), replay);
    assertEquals(2, producer.history().size());
    assertEquals(Optional.of(FrontierRecords.scheduled(URL, NOW_MS)), stored(URL));
  }

  @Test
  void storesAUrlRepeatedInABatchOnce() throws Exception {
    var result =
        ingestor().ingest(PARTITION, List.of(message(URL), message("HTTP://SITE1.test/a")));

    assertEquals(new Ingestor.Result(2, 0, 1), result);
    assertEquals(1, producer.history().size());
  }

  @Test
  void skipsBadMessagesAndKeepsTheRest() throws Exception {
    var batch =
        List.of(
            message(new byte[] {(byte) 0xff, 0x01}), // not a DiscoveredUrl
            message((byte[]) null), // empty message
            message("not a url"),
            message(""),
            message(URL));

    var result = ingestor().ingest(PARTITION, batch);

    assertEquals(new Ingestor.Result(5, 4, 1), result);
    assertEquals(1, producer.history().size());
    assertEquals(Optional.of(FrontierRecords.scheduled(URL, NOW_MS)), stored(URL));
  }

  @Test
  void sendsAndWritesNothingForABatchOfOnlyBadMessages() throws Exception {
    var result = ingestor().ingest(PARTITION, List.of(message("not a url")));

    assertEquals(new Ingestor.Result(1, 1, 0), result);
    assertEquals(0, producer.history().size());
  }

  @Test
  void handlesAnEmptyBatch() throws Exception {
    assertEquals(new Ingestor.Result(0, 0, 0), ingestor().ingest(PARTITION, List.of()));
    assertEquals(0, producer.history().size());
  }

  @Test
  void writesNothingToTheStoreWhenTheChangelogFails() throws Exception {
    var ingestor = ingestor(template(new FailingProducer()), NOW_MS);

    assertThrows(ExecutionException.class, () -> ingestor.ingest(PARTITION, List.of(message(URL))));
    assertEquals(Optional.empty(), stored(URL));
  }

  @Test
  void refusesAPartitionThatIsNotOpen() {
    assertThrows(IllegalStateException.class, () -> ingestor().ingest(7, List.of(message(URL))));
  }

  /**
   * A mock producer that stays open. {@code KafkaTemplate} closes its producer after each send,
   * which Spring's real producer factory ignores, but the mock factory passes on to the mock.
   */
  private static class OpenProducer extends MockProducer<byte[], byte[]> {
    OpenProducer() {
      super(true, null, new ByteArraySerializer(), new ByteArraySerializer());
    }

    @Override
    public void close(Duration timeout) {}
  }

  /**
   * Accepts every send and reports it as failed a moment later, from another thread, as a real
   * producer does when the broker is unreachable.
   */
  private static final class FailingProducer extends OpenProducer {
    @Override
    public synchronized Future<RecordMetadata> send(
        ProducerRecord<byte[], byte[]> record, Callback callback) {
      var error = new TimeoutException("broker unavailable");
      var result = new CompletableFuture<RecordMetadata>();
      CompletableFuture.runAsync(() -> {
        callback.onCompletion(null, error);
        result.completeExceptionally(error);
      });
      return result;
    }
  }
}
