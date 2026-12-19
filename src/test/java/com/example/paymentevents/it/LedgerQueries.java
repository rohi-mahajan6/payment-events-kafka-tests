package com.example.paymentevents.it;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.JdbcTemplate;

/** Read-only queries the tests assert on. */
public record LedgerQueries(JdbcTemplate jdbc) {

    public record Entry(long id, UUID eventId, String accountId, long signedAmountMinor, long sequence,
                        long balanceAfterMinor) {
    }

    public int entriesFor(UUID eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM ledger_entries WHERE event_id = ?", Integer.class, eventId);
    }

    public List<Entry> entriesForAccounts(Collection<String> accountIds) {
        return jdbc.query("""
                SELECT id, event_id, account_id, signed_amount_minor, sequence, balance_after_minor
                FROM ledger_entries WHERE account_id = ANY (?) ORDER BY id""",
                (rs, i) -> new Entry(rs.getLong(1), rs.getObject(2, UUID.class), rs.getString(3), rs.getLong(4),
                        rs.getLong(5), rs.getLong(6)),
                (Object) accountIds.toArray(String[]::new));
    }

    public int processedFor(Collection<String> accountIds) {
        return jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE account_id = ANY (?)", Integer.class,
                (Object) accountIds.toArray(String[]::new));
    }

    public Map<String, Long> balances(Collection<String> accountIds) {
        return jdbc.query("SELECT account_id, balance_minor FROM accounts WHERE account_id = ANY (?)",
                        (rs, i) -> Map.entry(rs.getString(1), rs.getLong(2)), (Object) accountIds.toArray(String[]::new))
                .stream().collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
