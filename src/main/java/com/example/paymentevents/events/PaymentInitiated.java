package com.example.paymentevents.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Published by the payment service to payment-initiated, keyed by accountId.
 *
 * @param eventId     unique per event; the ledger's idempotency key
 * @param sequence    per-account sequence number set by the producer (used to check ordering)
 * @param amountMinor amount in minor units (cents), always greater than 0
 */
public record PaymentInitiated(UUID eventId, UUID paymentId, String accountId, Direction direction,
                               long amountMinor, String currency, long sequence, Instant occurredAt) {
}
