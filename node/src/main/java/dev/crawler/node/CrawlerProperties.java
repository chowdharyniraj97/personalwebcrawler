package dev.crawler.node;

import java.nio.file.Path;
import java.util.Objects;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Node settings under {@code crawler.*}, with defaults in {@code application.yaml}. Each can be set
 * from the environment, such as {@code CRAWLER_INGEST_THREADS} for {@code crawler.ingest-threads}.
 *
 * @param ingestThreads consumer threads, each owning some partitions
 * @param dataDir where partition stores live
 * @param frontierCacheBytes RocksDB memory for all stores: cached reads and memtables
 * @param frontierWriteBufferBytes the part of that memory memtables may use
 */
@ConfigurationProperties("crawler")
public record CrawlerProperties(
    int ingestThreads, Path dataDir, long frontierCacheBytes, long frontierWriteBufferBytes) {

  public CrawlerProperties {
    Objects.requireNonNull(dataDir, "crawler.data-dir");
    if (ingestThreads <= 0) {
      throw new IllegalArgumentException(
          "crawler.ingest-threads must be positive: %d".formatted(ingestThreads));
    }
  }
}
