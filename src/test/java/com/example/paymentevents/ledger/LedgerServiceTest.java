package com.example.paymentevents.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.PaymentInitiated;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class LedgerServiceTest {

    private final LedgerRepository repository = mock(LedgerRepository.class);
    private final LedgerService service = new LedgerService(repository);

    private static PaymentInitiated event(Direction direction, long amount) {
        return new PaymentInitiated(UUID.randomUUID(), UUID.randomUUID(), "acc-1", direction, amount, "EUR", 1, Instant.now());
    }

    @Test
    void newEventStoresItsKeyThenMovesTheBalanceThenWritesTheEntry() {
        PaymentInitiated e = event(Direction.DEBIT, 400);
        when(repository.markProcessed(e)).thenReturn(true);
        when(repository.applyToBalance("acc-1", -400)).thenReturn(600L);

        LedgerService.Posting posting = service.post(e);

        assertThat(posting).isEqualTo(new LedgerService.Posting(false, true, 600));
        InOrder order = inOrder(repository);
        order.verify(repository).markProcessed(e);
        order.verify(repository).applyToBalance("acc-1", -400);
        order.verify(repository).insertEntry(e, 600);
        order.verify(repository).setBalanceAfter(e.eventId(), 600);
    }

    @Test
    void creditIsAppliedAsAPositiveAmount() {
        PaymentInitiated e = event(Direction.CREDIT, 250);
        when(repository.markProcessed(e)).thenReturn(true);
        when(repository.applyToBalance("acc-1", 250)).thenReturn(250L);

        assertThat(service.post(e).balanceAfterMinor()).isEqualTo(250);
    }

    @Test
    void duplicateEventWhoseSettledWasSentPostsNothingAndSendsNothing() {
        PaymentInitiated e = event(Direction.CREDIT, 100);
        when(repository.markProcessed(e)).thenReturn(false);
        when(repository.findProcessed(e.eventId()))
                .thenReturn(Optional.of(new LedgerRepository.ProcessedEvent(e.eventId(), 900, true)));

        LedgerService.Posting posting = service.post(e);

        assertThat(posting).isEqualTo(new LedgerService.Posting(true, false, 900));
        verify(repository, never()).applyToBalance(anyString(), anyLong());
        verify(repository, never()).insertEntry(any(), anyLong());
    }

    @Test
    void duplicateEventWhoseSettledWasNotSentAsksForItWithTheStoredBalance() {
        PaymentInitiated e = event(Direction.CREDIT, 100);
        when(repository.markProcessed(e)).thenReturn(false);
        when(repository.findProcessed(e.eventId()))
                .thenReturn(Optional.of(new LedgerRepository.ProcessedEvent(e.eventId(), 900, false)));

        assertThat(service.post(e)).isEqualTo(new LedgerService.Posting(true, true, 900));
        verify(repository, never()).applyToBalance(anyString(), anyLong());
    }
}
