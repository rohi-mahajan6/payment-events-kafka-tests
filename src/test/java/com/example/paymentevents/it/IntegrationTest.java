package com.example.paymentevents.it;

import static org.awaitility.Awaitility.await;

import com.example.paymentevents.ledger.LedgerConsumer;
import java.time.Duration;
import java.util.Collection;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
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

    @Autowired KafkaListenerEndpointRegistry listenerRegistry;
    @Value("${app.concurrency}") int concurrency;
    @Value("${app.partitions}") int partitions;

    /**
     * Waits until every consumer thread of the ledger listener owns partitions. While the
     * threads join the group one by one, Kafka rebalances, and a record being retried can
     * move to another thread whose retry count starts at 0 again. Tests about retries,
     * deliveries and ordering need the group settled first.
     */
    @BeforeEach
    void waitForSettledConsumerGroup() {
        ConcurrentMessageListenerContainer<?, ?> container = (ConcurrentMessageListenerContainer<?, ?>)
                listenerRegistry.getListenerContainer(LedgerConsumer.LISTENER_ID);
        if (!container.isRunning()) {
            container.start();
        }
        await().atMost(Duration.ofSeconds(60)).until(() -> {
            var children = container.getContainers();
            return children.size() == concurrency && children.stream().allMatch(c -> {
                Collection<TopicPartition> assigned = c.getAssignedPartitions();
                return assigned != null && !assigned.isEmpty();
            }) && children.stream().mapToInt(c -> c.getAssignedPartitions().size()).sum() == partitions;
        });
    }
}
