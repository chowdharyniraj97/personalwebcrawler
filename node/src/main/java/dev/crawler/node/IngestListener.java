package dev.crawler.node;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.rocksdb.RocksDBException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Receives each poll's records from {@code incoming} and ingests them one partition at a time.
 *
 * <p>Spring runs {@code crawler.ingest-threads} consumers, each on its own platform thread, and
 * calls this on the thread of the consumer that polled the records. When this returns, Spring
 * commits the batch's offsets. When it throws, nothing is committed and the error handler retries
 * the whole batch; partitions already ingested are then found stored and dropped.
 */
@Slf4j
@Component
@RequiredArgsConstructor
class IngestListener {
  private final Ingestor ingestor;

  @KafkaListener(
      id = "ingest",
      // Without this, Spring would use the id as the consumer group instead of the configured one.
      idIsGroup = false,
      topics = Topics.INCOMING,
      concurrency = "${crawler.ingest-threads}",
      batch = "true")
  void onBatch(List<ConsumerRecord<String, byte[]>> records)
      throws ExecutionException, InterruptedException, RocksDBException {
    var byPartition =
        records.stream()
            .collect(
                Collectors.groupingBy(
                    ConsumerRecord::partition, LinkedHashMap::new, Collectors.toList()));
    for (var entry : byPartition.entrySet()) {
      var result = ingestor.ingest(entry.getKey(), entry.getValue());
      log.debug("Partition {}: {}", entry.getKey(), result);
    }
  }
}
