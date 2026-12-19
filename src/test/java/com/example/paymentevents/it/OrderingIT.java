package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.payment.PaymentProducer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

/** 6 partitions, 3 consumer threads: events of different accounts are processed in parallel. */
@SpringBootTest(properties = "app.topic-suffix=-it-ordering")
@Import(TestHooks.Config.class)
class OrderingIT extends IntegrationTest {

    private static final int ACCOUNTS = 10;
    private static final int EVENTS_PER_ACCOUNT = 40;

    @Autowired PaymentProducer producer;
    @Autowired JdbcTemplate jdbc;
    @Autowired AppProperties app;
    @Autowired TestHooks hooks;
    @Value("${app.consumer-group}") String group;

    @BeforeEach
    void reset() {
        hooks.reset();
    }

    @Test
    void eventsOfOneAccountArePostedInTheOrderTheyWereSent() {
        List<String> accounts = accounts("order");
        Random random = new Random(20261219);
        Map<String, Integer> partitionOf = new HashMap<>();
        // interleave the accounts: seq 1 of every account, then seq 2 of every account, ...
        for (long seq = 1; seq <= EVENTS_PER_ACCOUNT; seq++) {
            for (String account : accounts) {
                PaymentInitiated e = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account,
                        random.nextBoolean() ? Direction.CREDIT : Direction.DEBIT, 1 + random.nextInt(10_000), "EUR",
                        seq, Instant.now());
                partitionOf.put(account, producer.send(e).partition());
            }
        }

        await().atMost(Duration.ofSeconds(60))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);
        LedgerQueries ledger = new LedgerQueries(jdbc);
        List<LedgerQueries.Entry> entries = ledger.entriesForAccounts(accounts);   // in commit order
        assertThat(entries).hasSize(ACCOUNTS * EVENTS_PER_ACCOUNT);

        Map<String, List<Long>> sequences = entries.stream().collect(Collectors.groupingBy(LedgerQueries.Entry::accountId,
                Collectors.mapping(LedgerQueries.Entry::sequence, Collectors.toList())));
        List<Long> expected = LongStream.rangeClosed(1, EVENTS_PER_ACCOUNT).boxed().toList();
        accounts.forEach(a -> assertThat(sequences.get(a)).as("sequences of %s in commit order", a).isEqualTo(expected));

        // each balance_after is the previous one plus this entry: no update was applied out of turn
        Map<String, Long> running = new HashMap<>();
        for (LedgerQueries.Entry e : entries) {
            long balance = running.merge(e.accountId(), e.signedAmountMinor(), Long::sum);
            assertThat(e.balanceAfterMinor()).as("balance after event %s", e.eventId()).isEqualTo(balance);
        }

        // the test only proves something if accounts really were consumed in parallel
        assertThat(new HashSet<>(partitionOf.values())).as("partitions used").hasSizeGreaterThan(1);
        assertThat(hooks.consumerThreads()).as("consumer threads that processed records").hasSizeGreaterThan(1);
    }

    @Test
    void allEventsOfOneAccountGoToOnePartition() {
        List<String> accounts = accounts("key");
        Map<String, Set<Integer>> partitions = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            for (String account : accounts) {
                RecordMetadata sent = producer.send(new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account,
                        Direction.CREDIT, 1, "EUR", i + 1, Instant.now()));
                partitions.computeIfAbsent(account, k -> new HashSet<>()).add(sent.partition());
            }
        }

        partitions.forEach((account, used) -> assertThat(used).as("partitions of %s", account).hasSize(1));
    }

    private static List<String> accounts(String prefix) {
        String run = UUID.randomUUID().toString().substring(0, 8);
        List<String> accounts = new ArrayList<>();
        for (int i = 0; i < ACCOUNTS; i++) {
            accounts.add(prefix + "-" + run + "-" + i);
        }
        return accounts;
    }
}
