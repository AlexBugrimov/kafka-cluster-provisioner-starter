package ru.dev.bug.kafka.cluster.provisioner.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import ru.dev.bug.kafka.cluster.provisioner.annotation.ClusterType;

import java.util.Map;
import java.util.Objects;

@ConfigurationProperties("kafka")
public record KafkaClustersProperties(
        Boolean enabled,
        Map<ClusterType, ClusterConfig> clusters) {

    public record ClusterConfig(
            String bootstrapServers,
            Map<String, Object> producer,
            Map<String, Object> consumer,
            Map<String, Object> properties
    ) {

        public Map<String, Object> producer() {
            return Objects.requireNonNullElse(producer, Map.of());
        }

        public Map<String, Object> consumer() {
            return Objects.requireNonNullElse(consumer, Map.of());
        }

        public Map<String, Object> properties() {
            return Objects.requireNonNullElse(properties, Map.of());
        }
    }
}