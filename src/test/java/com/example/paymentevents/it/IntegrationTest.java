package com.example.paymentevents.it;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * One Kafka broker and one Postgres for the whole test run, started on first use. Each test
 * class sets its own app.topic-suffix, so it gets its own topics and consumer group, and uses
 * its own account ids, so classes cannot see each other's events or rows.
 */
public abstract class IntegrationTest {

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse(System.getProperty("kafka.image", "apache/kafka:3.9.2")));

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse(System.getProperty("postgres.image", "postgres:17.12-alpine"))
                    .asCompatibleSubstituteFor("postgres"));

    static {
        Startables.deepStart(KAFKA, POSTGRES).join();
    }

    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }
}
