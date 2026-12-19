package com.example.paymentevents.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import java.io.File;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * The ledger consumer runs in its own JVM, which the test kills with destroyForcibly
 * (SIGKILL on Linux): no shutdown code runs, the Kafka consumer is never closed, nothing is
 * committed on the way out. Whatever the broker has as committed offsets at that instant is
 * what the restarted consumer starts from.
 */
class RealProcessKillIT {

    private static final String SUFFIX = "-it-kill";
    private static final String TOPIC = "payment-initiated" + SUFFIX;
    private static final String SETTLED = "payment-settled" + SUFFIX;
    private static final String GROUP = "ledger" + SUFFIX;
    private static final int EVENTS = 200;
    private static final int KILL_AFTER = 60;
    private static final long SLOW_MS = 20;

    private final EventCodec codec = new EventCodec();
    private final String bootstrap = IntegrationTest.KAFKA.getBootstrapServers();
    private final LedgerQueries ledger = new LedgerQueries(new JdbcTemplate(new DriverManagerDataSource(
            IntegrationTest.POSTGRES.getJdbcUrl(), IntegrationTest.POSTGRES.getUsername(),
            IntegrationTest.POSTGRES.getPassword())));
    private final List<Process> children = new ArrayList<>();

    @AfterEach
    void killChildren() {
        children.forEach(Process::destroyForcibly);
    }

    @Test
    void consumerProcessKilledMidBatchAndRestartedLosesNoMoneyAndPostsNothingTwice() throws Exception {
        Process first = startLedgerProcess(1, SLOW_MS);
        awaitGroupStable();

        List<String> accounts = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            accounts.add("kill-" + UUID.randomUUID());
        }
        List<PaymentInitiated> sent = send(accounts);

        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(20))
                .until(() -> ledger.processedFor(accounts) >= KILL_AFTER);
        first.destroyForcibly().waitFor();
        int postedAtKill = ledger.processedFor(accounts);
        long uncommittedAtKill = ConsumerLag.of(bootstrap, GROUP, TOPIC);
        System.out.printf("kill test: process killed with %d of %d events posted and %d records uncommitted%n",
                postedAtKill, EVENTS, uncommittedAtKill);
        assertThat(postedAtKill).as("events posted when the process was killed").isBetween(1, EVENTS - 1);

        startLedgerProcess(2, 0);
        // the restarted process has caught up when every record on the topic is committed
        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(500))
                .until(() -> ConsumerLag.of(bootstrap, GROUP, TOPIC) == 0);

        List<LedgerQueries.Entry> entries = ledger.entriesForAccounts(accounts);
        Map<UUID, Long> perEvent = entries.stream().collect(Collectors.groupingBy(LedgerQueries.Entry::eventId,
                Collectors.counting()));
        int lost = EVENTS - perEvent.size();
        long postedTwice = perEvent.values().stream().filter(n -> n > 1).count();
        System.out.printf("kill test: after restart %d of %d events posted, %d lost, %d posted more than once%n",
                perEvent.size(), EVENTS, lost, postedTwice);

        assertThat(lost).as("events lost: offset committed but never written to the ledger").isZero();
        assertThat(postedTwice).as("events posted more than once").isZero();
        Map<String, Long> expected = new HashMap<>();
        sent.forEach(e -> expected.merge(e.accountId(), e.direction().signed(e.amountMinor()), Long::sum));
        assertThat(ledger.balances(accounts)).as("balance per account").isEqualTo(expected);

        List<UUID> settled = TopicReader.readFor(bootstrap, SETTLED, Duration.ofSeconds(5)).stream()
                .filter(r -> accounts.contains(r.key())).map(r -> codec.decodeSettled(r.value()).eventId()).toList();
        assertThat(settled).as("payment-settled event ids")
                .containsAll(sent.stream().map(PaymentInitiated::eventId).toList());
    }

    private Process startLedgerProcess(int n, long slowMs) throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        List<String> command = List.of(java, "-cp", System.getProperty("java.class.path"),
                "-Dledger.slow-ms=" + slowMs,
                LedgerProcessMain.class.getName(),
                "--spring.main.web-application-type=none",
                "--spring.kafka.bootstrap-servers=" + bootstrap,
                "--spring.datasource.url=" + IntegrationTest.POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=" + IntegrationTest.POSTGRES.getUsername(),
                "--spring.datasource.password=" + IntegrationTest.POSTGRES.getPassword(),
                "--app.topic-suffix=" + SUFFIX,
                // a killed consumer leaves the group after 6 s instead of the default 45 s
                "--spring.kafka.consumer.properties.session.timeout.ms=6000",
                "--spring.kafka.consumer.properties.heartbeat.interval.ms=1000",
                // has no effect while auto-commit is off; with auto-commit on it commits every 100 ms
                "--spring.kafka.consumer.properties.auto.commit.interval.ms=100");
        File log = new File("target/failsafe-reports/RealProcessKillIT-ledger-process-" + n + ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.to(log)).start();
        children.add(process);
        return process;
    }

    /** Waits until the consumer group of the child process has 3 members sharing all 6 partitions. */
    private void awaitGroupStable() {
        await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(500)).until(() -> {
            try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
                ConsumerGroupDescription group = admin.describeConsumerGroups(List.of(GROUP)).describedGroups()
                        .get(GROUP).get();
                return group.state() == ConsumerGroupState.STABLE && group.members().size() == 3
                        && group.members().stream().allMatch(m -> !m.assignment().topicPartitions().isEmpty())
                        && group.members().stream().mapToInt(m -> m.assignment().topicPartitions().size()).sum() == 6;
            } catch (ExecutionException e) {
                return false;
            }
        });
    }

    private List<PaymentInitiated> send(List<String> accounts) throws Exception {
        Map<String, Object> config = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all");
        List<PaymentInitiated> sent = new ArrayList<>();
        Map<String, Long> seq = new HashMap<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            for (int i = 0; i < EVENTS; i++) {
                String account = accounts.get(i % accounts.size());
                PaymentInitiated e = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), account,
                        i % 3 == 0 ? Direction.DEBIT : Direction.CREDIT, 100 + i, "EUR",
                        seq.merge(account, 1L, Long::sum), Instant.now());
                producer.send(new ProducerRecord<>(TOPIC, account, codec.encode(e))).get();
                sent.add(e);
            }
        }
        return sent;
    }
}
