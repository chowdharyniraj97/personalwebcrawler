package dev.crawler.node;

import dev.crawler.frontier.FrontierStores;
import java.util.Collection;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.rocksdb.RocksDBException;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.stereotype.Component;

/**
 * Opens a partition's store when a consumer is given the partition, and closes it, keeping its
 * folder, when the partition is taken away or lost. Kafka calls these on the consumer's own thread
 * inside {@code poll}, so no batch from that consumer is being ingested at the time. Restoring a
 * store from the changelog is CRW-11.
 *
 * <p>Other threads use the store too, such as the scheduler. A partition is marked owned only after
 * its store is open, and on revocation its guard waits for their step in progress, then drops the
 * partition's host queues and closes the store.
 */
@Slf4j
@Component
@RequiredArgsConstructor
class StoreOpener implements ConsumerAwareRebalanceListener {
  private final FrontierStores stores;
  private final PartitionGuards guards;
  private final HostQueues queues;

  @Override
  public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    for (var partition : partitions) {
      try {
        stores.open(partition.partition());
      } catch (RocksDBException e) {
        throw new IllegalStateException("Cannot open the store of %s".formatted(partition), e);
      }
      guards.assigned(partition.partition());
    }
    log.info("Opened stores for {}", partitions);
  }

  /** Called after Spring has committed the offsets of everything ingested. */
  @Override
  public void onPartitionsRevokedAfterCommit(
      Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    close(partitions);
  }

  @Override
  public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
    close(partitions);
  }

  private void close(Collection<TopicPartition> partitions) {
    for (var partition : partitions) {
      var number = partition.partition();
      guards.revoke(
          number,
          () -> {
            queues.dropPartition(number);
            stores.close(number);
          });
    }
    log.info("Closed stores for {}", partitions);
  }
}
