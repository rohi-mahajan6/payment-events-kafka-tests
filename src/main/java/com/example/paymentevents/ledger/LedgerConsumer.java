package com.example.paymentevents.ledger;

import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.PaymentInitiated;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Reads payment-initiated, posts each event to the ledger and publishes payment-settled.
 *
 * Order of work for one record, and why:
 * 1. ledger transaction (idempotency key + balance + entry) commits;
 * 2. payment-settled is published and marked as sent;
 * 3. the Kafka offset is committed (manual ack, auto-commit off).
 * A crash anywhere before step 3 means the record is delivered again; the idempotency key
 * makes the second delivery post nothing, and a missing payment-settled is sent then.
 * Any exception goes to the error handler: retried, then the dead-letter topic.
 */
@Component
public class LedgerConsumer {

    public static final String LISTENER_ID = "ledger";

    private final EventCodec codec;
    private final LedgerService ledger;
    private final SettledPublisher settled;
    private final LedgerHooks hooks;

    public LedgerConsumer(EventCodec codec, LedgerService ledger, SettledPublisher settled, LedgerHooks hooks) {
        this.codec = codec;
        this.ledger = ledger;
        this.settled = settled;
        this.hooks = hooks;
    }

    @KafkaListener(id = LISTENER_ID, topics = "${app.topics.initiated}", groupId = "${app.consumer-group}",
            concurrency = "${app.concurrency}")
    public void onPaymentInitiated(ConsumerRecord<String, String> record) {
        // PLANTED DEFECT: the offset is no longer committed after the ledger write; the Kafka client auto-commits
        process(record, () -> { });
    }

    /** The work for one record. commitOffset runs last, after the ledger commit and payment-settled. */
    void process(ConsumerRecord<String, String> record, Runnable commitOffset) {
        hooks.beforeProcess(record);
        PaymentInitiated event = codec.decodeInitiated(record.value());
        LedgerService.Posting posting = ledger.post(event);
        hooks.afterLedgerCommit(event);
        if (posting.settledPending()) {
            settled.publish(event, posting.balanceAfterMinor());
            ledger.markSettledSent(event.eventId());
        }
        commitOffset.run();
    }
}
