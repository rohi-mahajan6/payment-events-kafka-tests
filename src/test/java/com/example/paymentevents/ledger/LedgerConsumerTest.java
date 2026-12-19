package com.example.paymentevents.ledger;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.EventCodec;
import com.example.paymentevents.events.InvalidPaymentEventException;
import com.example.paymentevents.events.PaymentInitiated;
import java.time.Instant;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.support.Acknowledgment;

class LedgerConsumerTest {

    private final EventCodec codec = new EventCodec();
    private final LedgerService ledger = mock(LedgerService.class);
    private final SettledPublisher publisher = mock(SettledPublisher.class);
    private final LedgerHooks hooks = mock(LedgerHooks.class);
    private final Acknowledgment ack = mock(Acknowledgment.class);
    private final LedgerConsumer consumer = new LedgerConsumer(codec, ledger, publisher, hooks);
    private final PaymentInitiated event = new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), "acc-1",
            Direction.CREDIT, 500, "EUR", 1, Instant.now());

    private ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>("payment-initiated", 0, 0, "acc-1", value);
    }

    @Test
    void offsetIsCommittedOnlyAfterTheLedgerCommitAndTheSettledEvent() {
        when(ledger.post(event)).thenReturn(new LedgerService.Posting(false, true, 500));

        consumer.onPaymentInitiated(record(codec.encode(event)), ack);

        InOrder order = inOrder(ledger, hooks, publisher, ack);
        order.verify(ledger).post(event);
        order.verify(hooks).afterLedgerCommit(event);
        order.verify(publisher).publish(event, 500);
        order.verify(ledger).markSettledSent(event.eventId());
        order.verify(ack).acknowledge();
    }

    @Test
    void duplicateWithSettledAlreadySentIsAcknowledgedWithoutPublishing() {
        when(ledger.post(event)).thenReturn(new LedgerService.Posting(true, false, 500));

        consumer.onPaymentInitiated(record(codec.encode(event)), ack);

        verify(publisher, never()).publish(any(), anyLong());
        verify(ack).acknowledge();
    }

    @Test
    void malformedRecordThrowsBeforeTouchingTheLedgerAndIsNotAcknowledged() {
        assertThatThrownBy(() -> consumer.onPaymentInitiated(record("{oops"), ack))
                .isInstanceOf(InvalidPaymentEventException.class);

        verifyNoInteractions(ledger, publisher, ack);
    }

    @Test
    void failedSettledPublishLeavesTheEventUnmarkedAndUnacknowledged() {
        when(ledger.post(event)).thenReturn(new LedgerService.Posting(false, true, 500));
        doThrow(new IllegalStateException("broker down")).when(publisher).publish(event, 500);

        assertThatThrownBy(() -> consumer.onPaymentInitiated(record(codec.encode(event)), ack))
                .hasMessage("broker down");

        verify(ledger, never()).markSettledSent(any());
        verifyNoInteractions(ack);
    }
}
