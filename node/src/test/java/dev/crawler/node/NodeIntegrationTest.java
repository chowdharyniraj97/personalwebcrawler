package dev.crawler.node;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.crawler.frontier.FrontierStores;
import dev.crawler.frontier.proto.FrontierRecord;
import dev.crawler.urlcore.Fingerprint;
import dev.crawler.urlcore.RegisteredDomain;
import dev.crawler.urlcore.proto.DiscoveredUrl;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.rocksdb.RocksDBException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

/**
 * The whole node against a real, embedded Kafka broker: messages in {@code incoming} end up in the
 * stores and the changelog, and their offsets are committed.
 */
@SpringBootTest(
    properties = {
      "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
      "crawler.ingest-threads=2",
      "crawler.data-dir=build/test-frontier/${random.uuid}"
    })
@EmbeddedKafka(
    partitions = 2,
    topics = {Topics.INCOMING, Topics.CHANGELOG})
class NodeIntegrationTest {
  private static final String GROUP = "crawler-frontier";
  private static final List<String> URLS =
      List.of(
          "http://site1.test/a",
          "http://site1.test/b",
          "http://site2.test/a",
          "http://site3.test/");

  @Autowired EmbeddedKafkaBroker broker;
  @Autowired FrontierStores stores;

  @Test
  void ingestsUrlsIntoTheStoresAndTheChangelogAndCommitsTheirOffsets() throws Exception {
    var partitionOf = new HashMap<String, Integer>();
    try (var producer =
        new KafkaProducer<>(
            Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
            new StringSerializer(),
            new ByteArraySerializer())) {
      for (var url : URLS) {
        var value = DiscoveredUrl.newBuilder().setUrl(url).build().toByteArray();
        var sent =
            producer.send(
                new ProducerRecord<>(Topics.INCOMING, RegisteredDomain.ofUrl(url), value));
        partitionOf.put(url, sent.get().partition());
      }
      // A bad message and a repeat: neither may stop the batch or add a record.
      producer.send(new ProducerRecord<>(Topics.INCOMING, "site1.test", new byte[] {(byte) 0xff}));
      var repeat = DiscoveredUrl.newBuilder().setUrl(URLS.getFirst()).build().toByteArray();
      producer.send(new ProducerRecord<>(Topics.INCOMING, "site1.test", repeat)).get();
    }
    var sentMessages = URLS.size() + 2;

    await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(() -> assertEquals(sentMessages, committedOffsets()));

    for (var url : URLS) {
      assertEquals(url, stored(partitionOf.get(url), url).getUrl());
    }
    var changelog = readChangelog();
    assertEquals(URLS.size(), changelog.size());
    changelog.forEach((fingerprint, partition) ->
        assertEquals(partitionOfFingerprint(partitionOf, fingerprint), partition));
  }

  private FrontierRecord stored(int partition, String url) throws RocksDBException {
    return stores.get(partition).get(Fingerprint.of(url)).orElseThrow();
  }

  private static int partitionOfFingerprint(Map<String, Integer> partitionOf, long fingerprint) {
    return partitionOf.entrySet().stream()
        .filter(entry -> Fingerprint.of(entry.getKey()) == fingerprint)
        .findFirst()
        .orElseThrow()
        .getValue();
  }

  private long committedOffsets() throws ExecutionException, InterruptedException {
    try (var admin =
        Admin.create(
            Map.<String, Object>of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()))) {
      return admin
          .listConsumerGroupOffsets(GROUP)
          .partitionsToOffsetAndMetadata()
          .get()
          .values()
          .stream()
          .mapToLong(OffsetAndMetadata::offset)
          .sum();
    }
  }

  /** Every changelog message, as fingerprint → the partition it was written to. */
  private Map<Long, Integer> readChangelog() {
    Map<String, Object> config =
        Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
            ConsumerConfig.GROUP_ID_CONFIG, "changelog-reader",
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    try (var consumer =
        new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
      consumer.subscribe(List.of(Topics.CHANGELOG));
      var records = KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), URLS.size());
      var result = new HashMap<Long, Integer>();
      records.forEach(record ->
          result.put(java.nio.ByteBuffer.wrap(record.key()).getLong(), record.partition()));
      return result;
    }
  }
}
