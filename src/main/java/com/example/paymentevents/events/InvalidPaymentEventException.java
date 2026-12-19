package com.example.paymentevents.events;

/** The record on payment-initiated is not a valid PaymentInitiated event (bad JSON or bad field values). */
public class InvalidPaymentEventException extends RuntimeException {

    public InvalidPaymentEventException(String message) {
        super(message);
    }

    public InvalidPaymentEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
