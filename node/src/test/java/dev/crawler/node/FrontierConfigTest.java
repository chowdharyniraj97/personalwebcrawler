package dev.crawler.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.util.backoff.BackOffExecution;

class FrontierConfigTest {
  @Test
  void retriesFasterAtFirstThenEvery30Seconds() {
    var execution = FrontierConfig.retryForever().start();

    var waits = LongStream.generate(execution::nextBackOff).limit(7).toArray();

    assertEquals(1_000, waits[0]);
    assertEquals(2_000, waits[1]);
    assertEquals(16_000, waits[4]);
    assertEquals(30_000, waits[5]);
    assertEquals(30_000, waits[6]);
  }

  /** Giving up would skip the batch and commit its offsets, losing its URLs. */
  @Test
  void neverGivesUp() {
    var execution = FrontierConfig.retryForever().start();

    LongStream.range(0, 100_000)
        .forEach(i -> assertNotEquals(BackOffExecution.STOP, execution.nextBackOff()));
  }

  @Test
  void acceptsValidProperties() {
    var properties = new CrawlerProperties(4, Path.of("data"), 256, 128);

    assertEquals(4, properties.ingestThreads());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  void rejectsAThreadCountThatIsNotPositive(int threads) {
    assertThrows(
        IllegalArgumentException.class,
        () -> new CrawlerProperties(threads, Path.of("data"), 256, 128));
  }

  @Test
  void rejectsAMissingDataDir() {
    assertThrows(NullPointerException.class, () -> new CrawlerProperties(4, null, 256, 128));
  }
}
