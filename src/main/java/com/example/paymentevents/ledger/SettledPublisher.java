package com.example.paymentevents.ledger;

import com.example.paymentevents.config.AppProperties;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.events.PaymentSettled;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SettledPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final EventCodec codec;
    private final AppProperties app;
    private final Clock clock;

    public SettledPublisher(KafkaTemplate<String, String> kafka, EventCodec codec, AppProperties app) {
        this.kafka = kafka;
        this.codec = codec;
        this.app = app;
        this.clock = Clock.systemUTC();
    }

    /** Publishes payment-settled and waits for the broker to acknowledge it. */
    public void publish(PaymentInitiated e, long balanceAfterMinor) {
        PaymentSettled settled = new PaymentSettled(e.eventId(), e.paymentId(), e.accountId(), e.direction(),
                e.amountMinor(), e.currency(), balanceAfterMinor, Instant.now(clock));
        try {
            kafka.send(app.topics().settled(), e.accountId(), codec.encode(settled)).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while publishing payment-settled", ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new IllegalStateException("payment-settled not acknowledged for " + e.eventId(), ex);
        }
    }
}
