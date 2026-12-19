package com.example.paymentevents.events;

/** CREDIT adds to the account balance, DEBIT takes from it. */
public enum Direction {
    CREDIT, DEBIT;

    public long signed(long amountMinor) {
        return this == CREDIT ? amountMinor : -amountMinor;
    }
}
