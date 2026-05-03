package ru.dev.bug.kafka.cluster.provisioner.annotation;

import org.junit.jupiter.api.Test;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.kafka.annotation.KafkaListener;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaClusterListenerTest {

    @Test
    void shouldContainExpressionInContainerFactory() {
        var attributes = AnnotatedElementUtils.getMergedAnnotationAttributes(
                TestService.class.getDeclaredMethods()[0],
                KafkaListener.class
        );

        assertThat(attributes).isNotNull();

        String containerFactory = (String) attributes.get("containerFactory");

        assertThat(containerFactory)
                .as("Container factory should contain SpEL expression for cluster id")
                .contains("__cluster_id__.getId()")
                .contains("ContainerFactory");
    }

    @SuppressWarnings("unused")
    static class TestService {
        @KafkaClusterListener(cluster = ClusterType.DEFAULT, topics = "test-topic")
        public void listen(String message) {}
    }
}