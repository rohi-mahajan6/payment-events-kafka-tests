package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.ledger.LedgerConsumer;
import com.example.paymentevents.payment.PaymentProducer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

/** retry.attempts is 3: a failing record is delivered 3 times, then dead-lettered. */
@SpringBootTest(properties = "app.topic-suffix=-it-poison")
@Import(TestHooks.Config.class)
class PoisonMessageIT extends IntegrationTest {

    @Autowired PaymentProducer producer;
    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    @Autowired AppProperties app;
    @Autowired TestHooks hooks;
    @Autowired KafkaListenerEndpointRegistry registry;

    @BeforeEach
    void reset() {
        hooks.reset();
    }

    @Test
    void malformedJsonIsTriedThreeTimesThenDeadLetteredAndTheNextEventIsPosted() {
        String account = "poison-" + UUID.randomUUID();
        String poison = "{\"eventId\": this is not json";

        assertPoisonHandled(account, poison, "not a valid PaymentInitiated");
    }

    @Test
    void eventWithANegativeAmountIsTriedThreeTimesThenDeadLetteredAndTheNextEventIsPosted() {
        String account = "poison-" + UUID.randomUUID();
        PaymentInitiated valid = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.CREDIT, 500,
                "EUR", 1, Instant.now());
        String poison = codec.encode(valid).replace("\"amountMinor\":500", "\"amountMinor\":-500");

        assertPoisonHandled(account, poison, "amountMinor must be greater than 0");
    }

    private void assertPoisonHandled(String account, String poison, String reason) {
        RecordMetadata bad = producer.sendRaw(account, poison);
        // same key, so same partition: this one is only reached after the poison record is dealt with
        PaymentInitiated next = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.CREDIT, 250,
                "EUR", 2, Instant.now());
        producer.send(next);

        LedgerQueries ledger = new LedgerQueries(jdbc);
        await().atMost(Duration.ofSeconds(30)).until(() -> ledger.entriesFor(next.eventId()) == 1);
        assertThat(hooks.deliveriesOf(bad)).as("deliveries of the poison record").isEqualTo(3);
        assertThat(ledger.balances(List.of(account))).containsEntry(account, 250L);
        assertThat(registry.getListenerContainer(LedgerConsumer.LISTENER_ID).isRunning()).isTrue();

        List<ConsumerRecord<String, String>> dead = TopicReader.readUntil(KAFKA.getBootstrapServers(),
                        app.topics().deadLetter(), Duration.ofSeconds(15),
                        rs -> rs.stream().anyMatch(r -> account.equals(r.key())))
                .stream().filter(r -> account.equals(r.key())).toList();
        assertThat(dead).as("records on %s for this account", app.topics().deadLetter()).singleElement().satisfies(r -> {
            assertThat(r.value()).isEqualTo(poison);
            assertThat(r.partition()).isEqualTo(bad.partition());
            assertThat(header(r, "kafka_dlt-original-topic")).isEqualTo(app.topics().initiated());
            assertThat(header(r, "kafka_dlt-original-offset")).isNotNull();
            assertThat(header(r, "kafka_dlt-exception-message")).contains(reason);
        });
    }

    private static String header(ConsumerRecord<String, String> r, String name) {
        Header h = r.headers().lastHeader(name);
        if (h == null) {
            return null;
        }
        if (name.endsWith("offset")) {
            return String.valueOf(java.nio.ByteBuffer.wrap(h.value()).getLong());
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }
}
