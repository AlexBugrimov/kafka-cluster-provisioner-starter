package ru.dev.bug.kafka.cluster.provisioner.core;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.AbstractBeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import ru.dev.bug.kafka.cluster.provisioner.annotation.ClusterType;
import ru.dev.bug.kafka.cluster.provisioner.annotation.KafkaCluster;
import ru.dev.bug.kafka.cluster.provisioner.configuration.KafkaProvisionerAutoConfiguration;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaClusterProvisioningTechnicalTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(KafkaProvisionerAutoConfiguration.class));

    @Test
    void shouldRegisterAllInfrastructureBeansWithCorrectNamingAndQualifiersForEachCluster() {
        contextRunner
                .withPropertyValues(
                        "kafka.clusters.kl1.bootstrap-servers=localhost:9092",
                        "kafka.clusters.kl1.producer.acks=all",
                        "kafka.clusters.kl1.consumer.group-id=kl-group",
                        "kafka.clusters.kl2.bootstrap-servers=localhost:19092"
                )
                .run(context -> {
                    assertThat(context).hasBean("kl1ProducerFactory");
                    assertThat(context).hasBean("kl1KafkaTemplate");
                    assertThat(context).hasBean("kl1ContainerFactory");

                    assertThat(context).hasBean("kl2ProducerFactory");
                    assertThat(context).hasBean("kl2KafkaTemplate");
                    assertThat(context).doesNotHaveBean("kl2ContainerFactory");

                    var beanFactory = context.getBeanFactory();
                    var mkmTemplateDef = (AbstractBeanDefinition) beanFactory.getBeanDefinition("kl1KafkaTemplate");

                    var qualifier = mkmTemplateDef.getQualifier(KafkaCluster.class.getName());
                    assertThat(qualifier).isNotNull();
                    assertThat(qualifier.getAttribute("value")).isEqualTo(ClusterType.KL1);
                });
    }

    @Test
    void shouldCorrectlyMergeGeneralPropertiesWithSpecificProducerAndConsumerConfigs() {
        contextRunner
                .withPropertyValues(
                        "kafka.clusters.kl1.bootstrap-servers=localhost:9092",
                        "kafka.clusters.kl1.properties[schema.registry.url]=http://registry:8081",
                        "kafka.clusters.kl1.properties.common-key=common-value",
                        "kafka.clusters.kl1.producer.specific-key=producer-value"
                )
                .run(context -> {
                    ProducerFactory<?, ?> factory = context.getBean("kl1ProducerFactory", ProducerFactory.class);
                    var configs = factory.getConfigurationProperties();

                    assertThat(configs).containsEntry("schema.registry.url", "http://registry:8081");
                    assertThat(configs).containsEntry("common-key", "common-value");
                    assertThat(configs).containsEntry("specific-key", "producer-value");
                    assertThat(configs).containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
                });
    }

    @Test
    void shouldGracefullySkipProvisioningWhenConfigurationIsMissingOrDisabled() {
        contextRunner
                .withPropertyValues("kafka.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(KafkaClusterRegistrar.class);
                    assertThat(context).doesNotHaveBean(KafkaTemplate.class);
                });

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(KafkaProvisionerAutoConfiguration.class))
                .run(context -> assertThat(context).doesNotHaveBean(KafkaTemplate.class));
    }

    @Test
    void shouldReturnEarlyWhenPropertiesAreMissing() {
        contextRunner
                .withPropertyValues("some.other.prop=value")
                .run(context ->
                        assertThat(context).doesNotHaveBean(DefaultKafkaProducerFactory.class));
    }

    @Test
    void shouldReturnEarlyWhenClustersAreNull() {
        contextRunner
                .withPropertyValues("kafka.some-prop=value")
                .run(context ->
                    assertThat(context).doesNotHaveBean(DefaultKafkaProducerFactory.class));
    }
}