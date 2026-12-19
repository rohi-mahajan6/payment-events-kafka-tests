package com.example.paymentevents.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * JSON encoding of the events. Kafka carries plain strings; parsing happens here, inside the
 * listener, so a malformed record goes through the same retry and dead-letter path as any
 * other failure and its original bytes reach the dead-letter topic unchanged.
 */
@Component
public class EventCodec {

    private static final Pattern CURRENCY = Pattern.compile("[A-Z]{3}");

    private final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES);

    public String encode(Object event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot encode " + event, e);
        }
    }

    public PaymentInitiated decodeInitiated(String json) {
        PaymentInitiated event = read(json, PaymentInitiated.class);
        validate(event);
        return event;
    }

    public PaymentSettled decodeSettled(String json) {
        return read(json, PaymentSettled.class);
    }

    static void validate(PaymentInitiated e) {
        if (e.eventId() == null || e.paymentId() == null) {
            throw new InvalidPaymentEventException("eventId and paymentId are required");
        }
        if (e.accountId() == null || e.accountId().isBlank()) {
            throw new InvalidPaymentEventException("accountId is required");
        }
        if (e.direction() == null) {
            throw new InvalidPaymentEventException("direction is required");
        }
        if (e.amountMinor() <= 0) {
            throw new InvalidPaymentEventException("amountMinor must be greater than 0, was " + e.amountMinor());
        }
        if (e.currency() == null || !CURRENCY.matcher(e.currency()).matches()) {
            throw new InvalidPaymentEventException("currency must be 3 capital letters, was " + e.currency());
        }
    }

    private <T> T read(String json, Class<T> type) {
        if (json == null) {
            throw new InvalidPaymentEventException("record value is null");
        }
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new InvalidPaymentEventException("not a valid " + type.getSimpleName() + ": " + e.getOriginalMessage(), e);
        }
    }
}
