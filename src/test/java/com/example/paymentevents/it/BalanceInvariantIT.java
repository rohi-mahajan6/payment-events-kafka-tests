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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = "app.topic-suffix=-it-invariant")
@Import(TestHooks.Config.class)
class BalanceInvariantIT extends IntegrationTest {

    private static final int EVENTS = 1000;
    private static final int ACCOUNTS = 25;
    private static final long SEED = 20261219L;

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
    void thousandRandomEventsWithRedeliveriesLeaveEveryBalanceEqualToItsCreditsMinusDebits() {
        Random random = new Random(SEED);
        String run = UUID.randomUUID().toString().substring(0, 8);
        List<String> accounts = new ArrayList<>();
        for (int i = 0; i < ACCOUNTS; i++) {
            accounts.add("inv-" + run + "-" + i);
        }
        List<PaymentInitiated> unique = new ArrayList<>();
        Map<String, Long> sequence = new HashMap<>();
        int redeliveries = 0;

        for (int i = 0; i < EVENTS; i++) {
            String account = accounts.get(random.nextInt(ACCOUNTS));
            PaymentInitiated e = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account,
                    random.nextBoolean() ? Direction.CREDIT : Direction.DEBIT, 1 + random.nextInt(100_000), "EUR",
                    sequence.merge(account, 1L, Long::sum), Instant.now());
            producer.send(e);
            unique.add(e);
            if (random.nextInt(100) < 5) {   // about 5%: deliver an earlier event again, as a retrying producer would
                producer.send(unique.get(random.nextInt(unique.size())));
                redeliveries++;
            }
        }
        assertThat(redeliveries).as("redelivered events sent").isPositive();

        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofSeconds(1))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);

        LedgerQueries ledger = new LedgerQueries(jdbc);
        List<LedgerQueries.Entry> entries = ledger.entriesForAccounts(accounts);
        assertThat(entries).as("ledger entries").hasSize(EVENTS);
        assertThat(entries.stream().map(LedgerQueries.Entry::eventId).distinct().count()).isEqualTo(EVENTS);

        Map<String, Long> expected = new HashMap<>();
        unique.forEach(e -> expected.merge(e.accountId(), e.direction().signed(e.amountMinor()), Long::sum));
        Map<String, Long> balances = ledger.balances(accounts);
        assertThat(balances).as("balance per account").isEqualTo(expected);
        assertThat(balances.values().stream().mapToLong(Long::longValue).sum())
                .as("total balance").isEqualTo(unique.stream().mapToLong(e -> e.direction().signed(e.amountMinor())).sum());

        Map<String, Long> fromEntries = entries.stream().collect(Collectors.groupingBy(LedgerQueries.Entry::accountId,
                Collectors.summingLong(LedgerQueries.Entry::signedAmountMinor)));
        assertThat(fromEntries).as("sum of ledger entries per account").isEqualTo(expected);

        // every record was processed (lag 0), so payment-settled is complete: read all of it
        List<ConsumerRecord<String, String>> settled = TopicReader.readFor(KAFKA.getBootstrapServers(),
                        app.topics().settled(), Duration.ofSeconds(10))
                .stream().filter(r -> accounts.contains(r.key())).toList();
        assertThat(settled).as("payment-settled records").hasSize(EVENTS);
        assertThat(settled.stream().map(r -> codec.decodeSettled(r.value()).eventId()).distinct().count())
                .isEqualTo(EVENTS);
    }
}
