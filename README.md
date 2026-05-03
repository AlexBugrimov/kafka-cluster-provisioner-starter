# Kafka Cluster Provisioner

A lightweight Spring Boot starter designed to simplify the configuration and usage of multiple Kafka clusters within a single application. This library leverages **Java 21**, **Spring Boot 3.x**, and **Jakarta EE 10**.

## Features

- **Dynamic Bean Registration**: Automatically creates `ProducerFactory`, `KafkaTemplate`, and `ConcurrentKafkaListenerContainerFactory` for each configured cluster.
- **Type-Safe Configuration**: Utilizes a centralized `ClusterType` enum to manage cluster identities.
- **Smart Annotations**: Provides `@KafkaClusterListener` to eliminate boilerplate when defining listeners for specific clusters.
- **Qualifier Support**: Custom `@KafkaCluster` qualifier for easy injection of cluster-specific `KafkaTemplate`.

## Configuration

Define your clusters in `application.yml` using the keys corresponding to your `ClusterType` IDs:

```yaml
kafka:
  clusters:
    MAIN:
      bootstrap-servers: main-kafka:9092
      producer:
        retries: 3
      consumer:
        group-id: main-service-group
    ANALYTICS:
      bootstrap-servers: analytics-kafka:9092
      properties:
        security.protocol: SASL_SSL
```

## Usage
### Listening to Messages
Use instead of the standard . It automatically resolves the correct based on the provided cluster. `@KafkaClusterListener``@KafkaListener``containerFactory`

```java
@Component
public class MyConsumer {

    @KafkaClusterListener(
        cluster = ClusterType.MAIN, 
        topics = "orders-topic"
    )
    public void handleOrder(String message) {
        // Logic for Main cluster
    }
}
```

### Producing Messages
Inject the required using the qualifier: `KafkaTemplate``@KafkaCluster`

```java
@Service
public class MyProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public MyProducer(@KafkaCluster(ClusterType.MAIN) KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(String payload) {
        kafkaTemplate.send("orders-topic", payload);
    }
}
```

## Technical Overview
- : A that binds properties from the environment and registers beans using the following naming convention:
    - Producer Factory: `{clusterId}ProducerFactory`
    - Kafka Template: `{clusterId}KafkaTemplate`
    - Container Factory: `{clusterId}ContainerFactory`

**KafkaClusterRegistrar**`BeanDefinitionRegistryPostProcessor`
- **SpEL Integration**: The uses Spring Expression Language (SpEL) to dynamically resolve the container factory name at runtime, ensuring seamless integration with Spring's infrastructure. `@KafkaClusterListener``@KafkaListener`

## Requirements
- **Java SDK**: 21
- **Framework**: Spring Boot 3+ / Spring Framework 6+
- **Specifications**: Jakarta EE 10
