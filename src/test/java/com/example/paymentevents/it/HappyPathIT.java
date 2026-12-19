package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.events.PaymentSettled;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "app.topic-suffix=-it-happy")
class HappyPathIT extends IntegrationTest {

    @Autowired TestRestTemplate http;
    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    @Autowired AppProperties app;

    @Test
    void onePaymentPostedOverHttpGivesOneLedgerRowAndOnePaymentSettled() {
        String account = "happy-" + UUID.randomUUID();
        LedgerQueries ledger = new LedgerQueries(jdbc);

        ResponseEntity<PaymentInitiated> response = http.postForEntity("/payments",
                new com.example.paymentevents.payment.PaymentController.PaymentRequest(account, Direction.CREDIT, 12_500, "EUR"),
                PaymentInitiated.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        PaymentInitiated sent = response.getBody();

        await().atMost(Duration.ofSeconds(30)).until(() -> ledger.entriesFor(sent.eventId()) == 1);
        List<LedgerQueries.Entry> entries = ledger.entriesForAccounts(List.of(account));
        assertThat(entries).singleElement().satisfies(e -> {
            assertThat(e.signedAmountMinor()).isEqualTo(12_500);
            assertThat(e.balanceAfterMinor()).isEqualTo(12_500);
            assertThat(e.sequence()).isEqualTo(1);
        });
        assertThat(ledger.balances(List.of(account))).containsEntry(account, 12_500L);

        List<ConsumerRecord<String, String>> settled = TopicReader.readFor(KAFKA.getBootstrapServers(),
                app.topics().settled(), Duration.ofSeconds(3)).stream().filter(r -> account.equals(r.key())).toList();
        assertThat(settled).singleElement().satisfies(r -> {
            PaymentSettled s = codec.decodeSettled(r.value());
            assertThat(s.eventId()).isEqualTo(sent.eventId());
            assertThat(s.paymentId()).isEqualTo(sent.paymentId());
            assertThat(s.balanceAfterMinor()).isEqualTo(12_500);
        });

        assertThat(http.getForObject("/accounts/" + account, String.class)).contains("\"balanceMinor\":12500");
    }

    @Test
    void unknownAccountBalanceIs404() {
        assertThat(http.getForEntity("/accounts/no-such-account", String.class).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }
}
