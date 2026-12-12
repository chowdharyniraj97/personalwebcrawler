package dev.crawler.node;

import java.util.Map;
import lombok.experimental.UtilityClass;

/** The topics a frontier node reads and writes, and the rule that ties them together. */
@UtilityClass
public class Topics {
  public final String INCOMING = "incoming";
  public final String CHANGELOG = "frontier-changelog";

  /**
   * Checks that both topics have the same number of partitions. Changelog records go to the
   * partition number their input came from, so a mismatch would put state on the wrong partition.
   * {@code kafka-topics.sh --if-not-exists} leaves an existing topic as it is, so this is the check
   * that catches a stale topic.
   *
   * @param partitionCounts partitions per topic name, as the cluster reports them
   * @throws IllegalStateException if a topic is missing, empty or the counts differ
   */
  public void requireSamePartitionCount(Map<String, Integer> partitionCounts) {
    var incoming = partitionCounts.getOrDefault(INCOMING, 0);
    var changelog = partitionCounts.getOrDefault(CHANGELOG, 0);
    if (incoming == 0 || !incoming.equals(changelog)) {
      throw new IllegalStateException(
          "%s and %s need the same, non-zero number of partitions, found %d and %d"
              .formatted(INCOMING, CHANGELOG, incoming, changelog));
    }
  }
}
