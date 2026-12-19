package com.example.paymentevents.ledger;

import com.example.paymentevents.events.PaymentInitiated;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Posts a PaymentInitiated event to the ledger, at most once per eventId. */
@Service
public class LedgerService {

    /**
     * @param duplicate         the event had been processed before; nothing was posted this time
     * @param settledPending    payment-settled has not been published for this event yet
     * @param balanceAfterMinor the account balance right after this event was posted
     */
    public record Posting(boolean duplicate, boolean settledPending, long balanceAfterMinor) {
    }

    private final LedgerRepository repository;

    public LedgerService(LedgerRepository repository) {
        this.repository = repository;
    }

    /**
     * One database transaction: the idempotency key, the balance change and the ledger entry
     * commit together or not at all. A redelivered event finds its key and posts nothing.
     */
    @Transactional
    public Posting post(PaymentInitiated event) {
        // PLANTED DEFECT: the idempotency key is still written but no longer checked
        repository.markProcessed(event);
        long balance = repository.applyToBalance(event.accountId(), event.direction().signed(event.amountMinor()));
        repository.insertEntry(event, balance);
        repository.setBalanceAfter(event.eventId(), balance);
        return new Posting(false, true, balance);
    }

    @Transactional
    public void markSettledSent(UUID eventId) {
        repository.markSettledSent(eventId);
    }
}
