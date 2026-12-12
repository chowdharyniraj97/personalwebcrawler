package dev.crawler.node;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * A frontier node: ingests discovered URLs from {@code incoming} into the partition stores it owns.
 *
 * <p>Spring runs the Kafka consumers, one thread each, and stops them on SIGTERM or Ctrl-C before
 * closing the stores and the producer.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class NodeApplication {
  static void main(String[] args) {
    SpringApplication.run(NodeApplication.class, args);
  }
}
