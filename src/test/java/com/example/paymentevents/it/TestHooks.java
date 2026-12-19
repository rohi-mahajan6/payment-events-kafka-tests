package com.example.paymentevents.it;

import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.ledger.LedgerHooks;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/** Counts deliveries per record and runs the failure a test sets up. */
public class TestHooks implements LedgerHooks {

    private final Map<String, AtomicInteger> deliveries = new ConcurrentHashMap<>();
    private final Set<String> threads = ConcurrentHashMap.newKeySet();
    private volatile Consumer<ConsumerRecord<String, String>> before = r -> { };
    private volatile Consumer<PaymentInitiated> afterCommit = e -> { };

    @Override
    public void beforeProcess(ConsumerRecord<String, String> record) {
        deliveries.computeIfAbsent(id(record.topic(), record.partition(), record.offset()), k -> new AtomicInteger())
                .incrementAndGet();
        threads.add(Thread.currentThread().getName());
        before.accept(record);
    }

    @Override
    public void afterLedgerCommit(PaymentInitiated event) {
        afterCommit.accept(event);
    }

    public void onBeforeProcess(Consumer<ConsumerRecord<String, String>> action) {
        this.before = action;
    }

    public void onAfterLedgerCommit(Consumer<PaymentInitiated> action) {
        this.afterCommit = action;
    }

    /** How often the consumer was handed this record. */
    public int deliveriesOf(RecordMetadata sent) {
        AtomicInteger n = deliveries.get(id(sent.topic(), sent.partition(), sent.offset()));
        return n == null ? 0 : n.get();
    }

    public Set<String> consumerThreads() {
        return Set.copyOf(threads);
    }

    public void reset() {
        before = r -> { };
        afterCommit = e -> { };
        deliveries.clear();
        threads.clear();
    }

    private static String id(String topic, int partition, long offset) {
        return topic + "/" + partition + "/" + offset;
    }

    @TestConfiguration
    public static class Config {
        @Bean
        @Primary
        TestHooks testHooks() {
            return new TestHooks();
        }
    }
}
