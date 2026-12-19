package com.example.paymentevents.events;

import java.time.Instant;
import java.util.UUID;

/** Published by the ledger to payment-settled after the ledger row is committed, keyed by accountId. */
public record PaymentSettled(UUID eventId, UUID paymentId, String accountId, Direction direction,
                             long amountMinor, String currency, long balanceAfterMinor, Instant settledAt) {
}
