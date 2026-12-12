package dev.crawler.node;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Map;
import org.junit.jupiter.api.Test;

class TopicsTest {
  @Test
  void acceptsTopicsWithTheSamePartitionCount() {
    assertDoesNotThrow(
        () -> Topics.requireSamePartitionCount(Map.of(Topics.INCOMING, 64, Topics.CHANGELOG, 64)));
  }

  @Test
  void acceptsASinglePartition() {
    assertDoesNotThrow(
        () -> Topics.requireSamePartitionCount(Map.of(Topics.INCOMING, 1, Topics.CHANGELOG, 1)));
  }

  @Test
  void rejectsDifferentCounts() {
    assertThrows(
        IllegalStateException.class,
        () -> Topics.requireSamePartitionCount(Map.of(Topics.INCOMING, 64, Topics.CHANGELOG, 32)));
  }

  @Test
  void rejectsAMissingTopic() {
    assertThrows(
        IllegalStateException.class,
        () -> Topics.requireSamePartitionCount(Map.of(Topics.INCOMING, 64)));
  }

  @Test
  void rejectsZeroPartitions() {
    assertThrows(
        IllegalStateException.class,
        () -> Topics.requireSamePartitionCount(Map.of(Topics.INCOMING, 0, Topics.CHANGELOG, 0)));
  }
}
