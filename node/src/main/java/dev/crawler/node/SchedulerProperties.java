package dev.crawler.node;

import java.time.Duration;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Scheduler and host queue settings under {@code crawler.scheduler.*}, with defaults in {@code
 * application.yaml}. Each can be set from the environment, such as {@code
 * CRAWLER_SCHEDULER_HOST_DELAY=2s}.
 *
 * @param interval time between scheduler passes
 * @param batchSize most URLs one pass moves from a partition to the queues
 * @param maxExamined most index entries one pass reads per partition, accepted or skipped
 * @param hostQueueCapacity URLs queued per host
 * @param hostDelay wait between two fetches of one host
 * @param hostIdleMax longest wait before an idle host is looked at again
 */
@ConfigurationProperties("crawler.scheduler")
public record SchedulerProperties(
    Duration interval,
    int batchSize,
    int maxExamined,
    int hostQueueCapacity,
    Duration hostDelay,
    Duration hostIdleMax) {

  public SchedulerProperties {
    Objects.requireNonNull(interval, "crawler.scheduler.interval");
    Objects.requireNonNull(hostDelay, "crawler.scheduler.host-delay");
    Objects.requireNonNull(hostIdleMax, "crawler.scheduler.host-idle-max");
    if (!interval.isPositive() || batchSize <= 0 || maxExamined < batchSize) {
      throw new IllegalArgumentException(
          "Need interval > 0, batch-size > 0 and max-examined >= batch-size, got %s, %d, %d"
              .formatted(interval, batchSize, maxExamined));
    }
  }
}
