package dev.crawler.node;

import dev.crawler.frontier.FrontierStores;
import java.io.IOException;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;

/** The frontier's beans, and how a failed batch is handled. */
@Configuration
class FrontierConfig {
  static final long FIRST_RETRY_MS = 1_000;
  static final long MAX_RETRY_MS = 30_000;

  /** Closed by Spring at shutdown, after the consumers have stopped. */
  @Bean(destroyMethod = "close")
  FrontierStores frontierStores(CrawlerProperties properties) throws IOException {
    return FrontierStores.create(
        properties.dataDir(),
        properties.frontierCacheBytes(),
        properties.frontierWriteBufferBytes());
  }

  @Bean
  Clock clock() {
    return Clock.systemUTC();
  }

  @Bean
  Ingestor ingestor(KafkaTemplate<byte[], byte[]> template, FrontierStores stores, Clock clock) {
    return new Ingestor(template, Topics.CHANGELOG, stores, clock);
  }

  @Bean
  HostQueues hostQueues(SchedulerProperties properties) {
    return new HostQueues(
        properties.hostQueueCapacity(), properties.hostDelay(), properties.hostIdleMax());
  }

  /**
   * Retries a failed batch forever, never skipping it: skipping would commit its offsets and lose
   * its URLs. Bad records do not fail a batch, since {@link Ingestor} skips them, so a failure is
   * Kafka or RocksDB being unavailable, and retrying heals it once they are back. Re-running a
   * batch is safe because ingest is idempotent.
   */
  @Bean
  DefaultErrorHandler ingestErrorHandler() {
    return new DefaultErrorHandler(retryForever());
  }

  /** Waits 1 s, 2 s, 4 s and so on between attempts, at most 30 s, with no limit on attempts. */
  static BackOff retryForever() {
    var backOff = new ExponentialBackOff(FIRST_RETRY_MS, 2.0);
    backOff.setMaxInterval(MAX_RETRY_MS);
    backOff.setMaxAttempts(Long.MAX_VALUE);
    backOff.setMaxElapsedTime(Long.MAX_VALUE);
    return backOff;
  }
}
