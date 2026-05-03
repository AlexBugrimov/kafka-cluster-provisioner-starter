package ru.dev.bug.kafka.cluster.provisioner.core;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.jspecify.annotations.NonNull;
import org.springframework.beans.factory.support.*;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import ru.dev.bug.kafka.cluster.provisioner.annotation.KafkaCluster;
import ru.dev.bug.kafka.cluster.provisioner.configuration.KafkaClustersProperties;

import java.util.HashMap;

public class KafkaClusterRegistrar implements BeanDefinitionRegistryPostProcessor {

    private final Environment environment;

    public KafkaClusterRegistrar(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void postProcessBeanDefinitionRegistry(@NonNull BeanDefinitionRegistry registry) {
        var props = Binder.get(environment)
                .bind("kafka", KafkaClustersProperties.class)
                .orElse(null);

        if (props == null || props.clusters() == null) return;

        props.clusters().forEach((type, config) -> {
            var clusterId = type.getId();

            var pfName = clusterId + "ProducerFactory";
            registry.registerBeanDefinition(pfName, BeanDefinitionBuilder
                    .genericBeanDefinition(DefaultKafkaProducerFactory.class, () -> {
                        var map = new HashMap<>(config.properties());
                        map.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
                        map.putAll(config.producer());
                        return new DefaultKafkaProducerFactory<>(map);
                    }).getBeanDefinition());

            var templateName = clusterId + "KafkaTemplate";
            var templateDef = (GenericBeanDefinition) BeanDefinitionBuilder
                    .genericBeanDefinition(KafkaTemplate.class)
                    .addConstructorArgReference(pfName)
                    .getBeanDefinition();

            templateDef.addQualifier(new AutowireCandidateQualifier(KafkaCluster.class, type));
            registry.registerBeanDefinition(templateName, templateDef);

            if (config.consumer() != null && !config.consumer().isEmpty()) {
                var cfName = clusterId + "ConsumerFactory";
                registry.registerBeanDefinition(cfName, BeanDefinitionBuilder
                        .genericBeanDefinition(DefaultKafkaConsumerFactory.class, () -> {
                            var map = new HashMap<>(config.properties());
                            map.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
                            map.putAll(config.consumer());
                            return new DefaultKafkaConsumerFactory<>(map);
                        }).getBeanDefinition());

                var lcfName = clusterId + "ContainerFactory";
                var containerFactoryDef = BeanDefinitionBuilder
                        .genericBeanDefinition(ConcurrentKafkaListenerContainerFactory.class)
                        .addPropertyReference("consumerFactory", cfName)
                        .getBeanDefinition();

                registry.registerBeanDefinition(lcfName, containerFactoryDef);
            }
        });
    }
}