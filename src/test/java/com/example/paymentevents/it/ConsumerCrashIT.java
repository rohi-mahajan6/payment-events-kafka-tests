package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.ledger.LedgerConsumer;
import com.example.paymentevents.payment.PaymentProducer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

/** max.poll.records is 50: each poll hands a consumer thread a batch of up to 50 records. */
@SpringBootTest(properties = "app.topic-suffix=-it-crash")
@Import(TestHooks.Config.class)
class ConsumerCrashIT extends IntegrationTest {

    @Autowired PaymentProducer producer;
    @Autowired JdbcTemplate jdbc;
    @Autowired EventCodec codec;
    @Autowired AppProperties app;
    @Autowired TestHooks hooks;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Value("${app.consumer-group}") String group;

    private MessageListenerContainer container;

    @BeforeEach
    void setUp() {
        hooks.reset();
        container = registry.getListenerContainer(LedgerConsumer.LISTENER_ID);
        if (!container.isRunning()) {
            container.start();
        }
    }

    @AfterEach
    void tearDown() {
        hooks.reset();
        if (!container.isRunning()) {
            container.start();
        }
    }

    @Test
    void consumerStoppedMidBatchAndRestartedLosesNoMoneyAndPostsNothingTwice() {
        List<String> accounts = List.of(acc(), acc(), acc(), acc(), acc(), acc(), acc(), acc());
        AtomicInteger processed = new AtomicInteger();
        AtomicBoolean stopRequested = new AtomicBoolean();
        hooks.onBeforeProcess(r -> {
            sleep(15);   // slow enough that the stop lands while batches are still being worked through
            if (processed.incrementAndGet() == 60 && stopRequested.compareAndSet(false, true)) {
                CompletableFuture.runAsync(container::stop);
            }
        });

        List<PaymentInitiated> sent = sendRoundRobin(accounts, 200);

        await().atMost(Duration.ofSeconds(30)).until(() -> stopRequested.get() && !container.isRunning());
        LedgerQueries ledger = new LedgerQueries(jdbc);
        int postedWhenStopped = ledger.processedFor(accounts);
        long uncommittedWhenStopped = ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated());
        System.out.printf("crash test: consumer stopped with %d of %d events posted and %d records uncommitted%n",
                postedWhenStopped, sent.size(), uncommittedWhenStopped);
        assertThat(postedWhenStopped).as("events posted when the consumer stopped").isBetween(1, 199);

        hooks.onBeforeProcess(r -> { });
        container.start();

        await().atMost(Duration.ofSeconds(60)).until(() -> ledger.processedFor(accounts) == sent.size());
        await().atMost(Duration.ofSeconds(30))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);
        assertEveryEventPostedExactlyOnce(accounts, sent);
    }

    @Test
    void crashAfterTheLedgerCommitBeforeTheOffsetCommitDoesNotPostTwiceOrLoseTheSettledEvent() {
        String account = acc();
        List<PaymentInitiated> sent = new ArrayList<>();
        PaymentInitiated[] target = new PaymentInitiated[1];
        AtomicBoolean crashed = new AtomicBoolean();
        hooks.onAfterLedgerCommit(e -> {
            if (target[0] != null && e.eventId().equals(target[0].eventId()) && crashed.compareAndSet(false, true)) {
                throw new IllegalStateException("simulated crash after the ledger commit");
            }
        });

        RecordMetadata targetRecord = null;
        for (int i = 1; i <= 20; i++) {
            PaymentInitiated e = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account, Direction.CREDIT,
                    100L * i, "EUR", i, Instant.now());
            if (i == 10) {
                target[0] = e;
            }
            RecordMetadata md = producer.send(e);
            if (i == 10) {
                targetRecord = md;
            }
            sent.add(e);
        }

        await().atMost(Duration.ofSeconds(30))
                .until(() -> ConsumerLag.of(KAFKA.getBootstrapServers(), group, app.topics().initiated()) == 0);
        assertThat(crashed).as("the crash was injected").isTrue();
        assertThat(hooks.deliveriesOf(targetRecord)).as("deliveries of the crashed record").isEqualTo(2);
        assertEveryEventPostedExactlyOnce(List.of(account), sent);
    }

    private void assertEveryEventPostedExactlyOnce(List<String> accounts, List<PaymentInitiated> sent) {
        LedgerQueries ledger = new LedgerQueries(jdbc);
        List<LedgerQueries.Entry> entries = ledger.entriesForAccounts(accounts);
        Map<UUID, Long> perEvent = entries.stream().collect(Collectors.groupingBy(LedgerQueries.Entry::eventId,
                Collectors.counting()));
        assertThat(perEvent).as("ledger entries per event").hasSize(sent.size());
        assertThat(perEvent.values()).as("ledger entries per event").containsOnly(1L);

        Map<String, Long> expected = new HashMap<>();
        sent.forEach(e -> expected.merge(e.accountId(), e.direction().signed(e.amountMinor()), Long::sum));
        assertThat(ledger.balances(accounts)).isEqualTo(expected);

        List<UUID> settled = TopicReader.readUntil(KAFKA.getBootstrapServers(), app.topics().settled(),
                        Duration.ofSeconds(30), rs -> settledIds(rs.stream().map(r -> r.value()).toList(), accounts)
                                .containsAll(sent.stream().map(PaymentInitiated::eventId).toList()))
                .stream().map(r -> r.value()).collect(Collectors.collectingAndThen(Collectors.toList(),
                        vs -> settledIds(vs, accounts)));
        assertThat(settled).as("payment-settled event ids").containsAll(sent.stream().map(PaymentInitiated::eventId).toList());
    }

    private List<UUID> settledIds(List<String> values, List<String> accounts) {
        return values.stream().map(codec::decodeSettled).filter(s -> accounts.contains(s.accountId()))
                .map(s -> s.eventId()).toList();
    }

    private List<PaymentInitiated> sendRoundRobin(List<String> accounts, int count) {
        List<PaymentInitiated> sent = new ArrayList<>();
        Map<String, Long> seq = accounts.stream().collect(Collectors.toMap(Function.identity(), a -> 0L));
        for (int i = 0; i < count; i++) {
            String account = accounts.get(i % accounts.size());
            long s = seq.merge(account, 1L, Long::sum);
            PaymentInitiated e = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account,
                    i % 3 == 0 ? Direction.DEBIT : Direction.CREDIT, 100 + i, "EUR", s, Instant.now());
            producer.send(e);
            sent.add(e);
        }
        return sent;
    }

    private static String acc() {
        return "crash-" + UUID.randomUUID();
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
