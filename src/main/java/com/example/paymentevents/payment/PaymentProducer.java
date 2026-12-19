package com.example.paymentevents.payment;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * The payment service side: publishes payment-initiated keyed by accountId, so all events of
 * one account land in one partition and are consumed in the order they were sent.
 */
@Component
public class PaymentProducer {

    private final KafkaTemplate<String, String> kafka;
    private final EventCodec codec;
    private final AppProperties app;
    private final Map<String, AtomicLong> sequences = new ConcurrentHashMap<>();

    public PaymentProducer(KafkaTemplate<String, String> kafka, EventCodec codec, AppProperties app) {
        this.kafka = kafka;
        this.codec = codec;
        this.app = app;
    }

    public PaymentInitiated initiate(String accountId, Direction direction, long amountMinor, String currency) {
        long sequence = sequences.computeIfAbsent(accountId, k -> new AtomicLong()).incrementAndGet();
        PaymentInitiated event = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), accountId, direction,
                amountMinor, currency, sequence, Instant.now());
        send(event);
        return event;
    }

    /** Sends an event as given (tests use this to send the same event twice). */
    public RecordMetadata send(PaymentInitiated event) {
        return sendRaw(event.accountId(), codec.encode(event));
    }

    /** Sends any string value, for example a malformed record. */
    public RecordMetadata sendRaw(String key, String value) {
        try {
            return kafka.send(app.topics().initiated(), key, value).get(10, TimeUnit.SECONDS).getRecordMetadata();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing payment-initiated", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("payment-initiated not acknowledged", e);
        }
    }
}
