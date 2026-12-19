package com.example.paymentevents.ledger;

import com.example.paymentevents.events.PaymentInitiated;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class LedgerRepository {

    public record ProcessedEvent(UUID eventId, long balanceAfterMinor, boolean settledSent) {
    }

    private final JdbcTemplate jdbc;

    public LedgerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Stores the idempotency key. Returns false if the event was already processed. */
    public boolean markProcessed(PaymentInitiated e) {
        return jdbc.update("""
                INSERT INTO processed_events (event_id, payment_id, account_id, balance_after_minor)
                VALUES (?, ?, ?, 0) ON CONFLICT (event_id) DO NOTHING""",
                e.eventId(), e.paymentId(), e.accountId()) == 1;
    }

    public Optional<ProcessedEvent> findProcessed(UUID eventId) {
        return jdbc.query("SELECT event_id, balance_after_minor, settled_sent FROM processed_events WHERE event_id = ?",
                (rs, i) -> new ProcessedEvent(rs.getObject(1, UUID.class), rs.getLong(2), rs.getBoolean(3)),
                eventId).stream().findFirst();
    }

    /** Adds a signed amount to the account (creating it at 0 first) and returns the new balance. */
    public long applyToBalance(String accountId, long signedAmountMinor) {
        return jdbc.queryForObject("""
                INSERT INTO accounts (account_id, balance_minor) VALUES (?, ?)
                ON CONFLICT (account_id) DO UPDATE SET balance_minor = accounts.balance_minor + EXCLUDED.balance_minor
                RETURNING balance_minor""", Long.class, accountId, signedAmountMinor);
    }

    public void insertEntry(PaymentInitiated e, long balanceAfterMinor) {
        jdbc.update("""
                INSERT INTO ledger_entries (event_id, payment_id, account_id, direction, amount_minor,
                    signed_amount_minor, currency, sequence, balance_after_minor)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                e.eventId(), e.paymentId(), e.accountId(), e.direction().name(), e.amountMinor(),
                e.direction().signed(e.amountMinor()), e.currency(), e.sequence(), balanceAfterMinor);
    }

    public void setBalanceAfter(UUID eventId, long balanceAfterMinor) {
        jdbc.update("UPDATE processed_events SET balance_after_minor = ? WHERE event_id = ?", balanceAfterMinor, eventId);
    }

    public void markSettledSent(UUID eventId) {
        jdbc.update("UPDATE processed_events SET settled_sent = TRUE WHERE event_id = ?", eventId);
    }

    public Optional<Long> balance(String accountId) {
        return jdbc.queryForList("SELECT balance_minor FROM accounts WHERE account_id = ?", Long.class, accountId)
                .stream().findFirst();
    }
}
