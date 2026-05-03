package ru.dev.bug.kafka.cluster.provisioner.configuration;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import ru.dev.bug.kafka.cluster.provisioner.core.KafkaClusterRegistrar;

@AutoConfiguration
@EnableConfigurationProperties(KafkaClustersProperties.class)
@ConditionalOnProperty(prefix = "kafka", name = "enabled", matchIfMissing = true)
public class KafkaProvisionerAutoConfiguration {

    @Bean
    public static KafkaClusterRegistrar kafkaClusterRegistrar(Environment environment) {
        return new KafkaClusterRegistrar(environment);
    }
}