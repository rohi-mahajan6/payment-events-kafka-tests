package com.example.paymentevents.ledger;

import com.example.paymentevents.events.PaymentInitiated;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Points in the consumer where tests inject failures: a slow record, a crash after the
 * database commit. The application uses the no-op default (see LedgerHooksConfig).
 */
public interface LedgerHooks {

    /** Called for every delivery of a record, before it is parsed. */
    default void beforeProcess(ConsumerRecord<String, String> record) {
    }

    /** Called after the ledger transaction committed and before payment-settled is published. */
    default void afterLedgerCommit(PaymentInitiated event) {
    }
}
