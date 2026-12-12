package dev.crawler.frontier;

import dev.crawler.frontier.proto.FrontierRecord;
import java.util.Objects;

/**
 * A URL that is due for crawling: its fingerprint and its record, as {@link PartitionStore} read
 * it.
 */
public record DueRecord(long fingerprint, FrontierRecord record) {
  public DueRecord {
    Objects.requireNonNull(record, "record");
  }
}
