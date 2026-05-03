package ru.dev.bug.kafka.cluster.provisioner.annotation;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class KafkaClusterListenerIntegrationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaAutoConfiguration.class))
            .withUserConfiguration(TestConfig.class)
            .withPropertyValues(
                    "spring.kafka.listener.auto-startup=false",
                    "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration"
            );

    @Test
    void shouldResolveContainerFactoryAndRegisterListener() {
        contextRunner.run(context -> {
            var registry = context.getBean(KafkaListenerEndpointRegistry.class);
            var container = registry.getListenerContainer("test-listener-id");

            assertThat(container)
                    .as("Kafka listener container should be registered")
                    .isNotNull();

            assertThat(container.getContainerProperties().getGroupId())
                    .isEqualTo("test-group");
        });
    }

    @Configuration
    @EnableKafka
    static class TestConfig {

        @Bean(name = "__cluster_id__")
        public ClusterType clusterId() {
            return ClusterType.DEFAULT;
        }

        @Bean("defaultContainerFactory")
        public ConcurrentKafkaListenerContainerFactory<Object, Object> defaultContainerFactory() {
            var factory = new ConcurrentKafkaListenerContainerFactory<>();

            @SuppressWarnings("unchecked")
            ConsumerFactory<Object, Object> consumerFactory = mock(ConsumerFactory.class);

            factory.setConsumerFactory(consumerFactory);
            factory.setAutoStartup(false);
            return factory;
        }

        @Bean
        public SampleListener sampleListener() {
            return new SampleListener();
        }
    }

    @SuppressWarnings("unused")
    static class SampleListener {
        @KafkaClusterListener(
                id = "test-listener-id",
                cluster = ClusterType.DEFAULT,
                topics = "test-topic",
                groupId = "test-group"
        )
        public void process(String message) {
        }
    }
}