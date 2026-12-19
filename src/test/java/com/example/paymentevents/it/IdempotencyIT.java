package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.payment.PaymentProducer;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "app.topic-suffix=-it-idempotency")
@Import(TestHooks.Config.class)
class IdempotencyIT extends IntegrationTest {

    @Autowired PaymentProducer producer;
    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    @Autowired AppProperties app;
    @Autowired TestHooks hooks;
    @Value("${app.consumer-group}") String group;

    @BeforeEach
    void reset() {
        hooks.reset();
    }

    @Test
    void sameEventDeliveredTwiceGivesOneLedgerEntryAndOnePaymentSettled() {
        String account = "idem-" + UUID.randomUUID();
        PaymentInitiated event = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.CREDIT,
                700, "EUR", 1, Instant.now());

        RecordMetadata first = producer.send(event);
        RecordMetadata second = producer.send(event);

        await().atMost(Duration.ofSeconds(30))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);
        assertThat(hooks.deliveriesOf(first)).isEqualTo(1);
        assertThat(hooks.deliveriesOf(second)).isEqualTo(1);

        LedgerQueries ledger = new LedgerQueries(jdbc);
        assertThat(ledger.entriesFor(event.eventId())).isEqualTo(1);
        assertThat(ledger.balances(List.of(account))).containsEntry(account, 700L);
        assertThat(settledFor(event.eventId())).isEqualTo(1);
    }

    @Test
    void duplicatesArrivingBetweenOtherEventsAreSkippedAndTheOthersPosted() {
        String account = "idem-" + UUID.randomUUID();
        PaymentInitiated a = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.CREDIT, 1000, "EUR", 1, Instant.now());
        PaymentInitiated b = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.DEBIT, 300, "EUR", 2, Instant.now());

        for (PaymentInitiated e : List.of(a, b, a, b, a)) {
            producer.send(e);
        }

        await().atMost(Duration.ofSeconds(30))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);
        LedgerQueries ledger = new LedgerQueries(jdbc);
        assertThat(ledger.entriesForAccounts(List.of(account))).extracting(LedgerQueries.Entry::eventId)
                .containsExactly(a.eventId(), b.eventId());
        assertThat(ledger.balances(List.of(account))).containsEntry(account, 700L);
        assertThat(settledFor(a.eventId())).isEqualTo(1);
        assertThat(settledFor(b.eventId())).isEqualTo(1);
    }

    private long settledFor(UUID eventId) {
        return TopicReader.readFor(KAFKA.getBootstrapServers(), app.topics().settled(), Duration.ofSeconds(3)).stream()
                .filter(r -> codec.decodeSettled(r.value()).eventId().equals(eventId)).count();
    }
}
