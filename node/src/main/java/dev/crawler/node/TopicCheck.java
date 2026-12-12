package dev.crawler.node;

import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.TopicDescription;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/**
 * Refuses to start the node unless both topics exist with the same number of partitions. Runs while
 * Spring creates beans, before any consumer starts.
 */
@Slf4j
@Component
@RequiredArgsConstructor
class TopicCheck implements InitializingBean {
  private final KafkaAdmin admin;

  @Override
  public void afterPropertiesSet() {
    var counts =
        admin.describeTopics(Topics.INCOMING, Topics.CHANGELOG).values().stream()
            .collect(Collectors.toMap(TopicDescription::name, t -> t.partitions().size()));
    Topics.requireSamePartitionCount(counts);
    log.info("Topics have {} partitions", counts.get(Topics.INCOMING));
  }
}
