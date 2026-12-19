package com.example.paymentevents.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class EventCodecTest {

    private final EventCodec codec = new EventCodec();
    private final PaymentInitiated event = new PaymentInitiated(
            UUID.fromString("00000000-0000-0000-0000-000000000001"), UUID.fromString("00000000-0000-0000-0000-000000000002"),
            "acc-1", Direction.DEBIT, 1250, "EUR", 7, Instant.parse("2026-12-19T10:00:00Z"));

    @Test
    void initiatedEventSurvivesEncodeAndDecodeUnchanged() {
        assertThat(codec.decodeInitiated(codec.encode(event))).isEqualTo(event);
    }

    @Test
    void encodedEventUsesIsoTimestampsAndMinorUnits() {
        String json = codec.encode(event);

        assertThat(json).contains("\"occurredAt\":\"2026-12-19T10:00:00Z\"", "\"amountMinor\":1250", "\"direction\":\"DEBIT\"");
    }

    @Test
    void unknownFieldsFromNewerProducersAreIgnored() {
        String json = codec.encode(event).replace("{", "{\"channel\":\"mobile\",");

        assertThat(codec.decodeInitiated(json)).isEqualTo(event);
    }

    @Test
    void settledEventSurvivesEncodeAndDecodeUnchanged() {
        PaymentSettled settled = new PaymentSettled(event.eventId(), event.paymentId(), "acc-1", Direction.CREDIT, 5, "EUR",
                -40, Instant.parse("2026-12-19T10:00:01Z"));

        assertThat(codec.decodeSettled(codec.encode(settled))).isEqualTo(settled);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "{\"eventId\":", "[]", "\"just a string\""})
    void malformedJsonIsRejectedAsAnInvalidEvent(String value) {
        assertThatThrownBy(() -> codec.decodeInitiated(value)).isInstanceOf(InvalidPaymentEventException.class)
                .hasMessageStartingWith("not a valid PaymentInitiated");
    }

    @Test
    void nullRecordValueIsRejected() {
        assertThatThrownBy(() -> codec.decodeInitiated(null)).isInstanceOf(InvalidPaymentEventException.class)
                .hasMessage("record value is null");
    }

    @Test
    void missingAmountIsRejectedInsteadOfDefaultingToZero() {
        String json = codec.encode(event).replace("\"amountMinor\":1250,", "");

        assertThatThrownBy(() -> codec.decodeInitiated(json)).isInstanceOf(InvalidPaymentEventException.class);
    }

    @ParameterizedTest
    @CsvSource({
            "'\"amountMinor\":1250', '\"amountMinor\":0', amountMinor must be greater than 0",
            "'\"amountMinor\":1250', '\"amountMinor\":-5', amountMinor must be greater than 0",
            "'\"currency\":\"EUR\"', '\"currency\":\"eur\"', currency must be 3 capital letters",
            "'\"accountId\":\"acc-1\"', '\"accountId\":\" \"', accountId is required",
            "'\"direction\":\"DEBIT\"', '\"direction\":null', direction is required",
    })
    void eventWithAnInvalidFieldValueIsRejectedWithTheReason(String from, String to, String reason) {
        String json = codec.encode(event).replace(from, to);

        assertThatThrownBy(() -> codec.decodeInitiated(json)).isInstanceOf(InvalidPaymentEventException.class)
                .hasMessageContaining(reason);
    }

    @Test
    void unknownDirectionIsRejected() {
        String json = codec.encode(event).replace("\"DEBIT\"", "\"REFUND\"");

        assertThatThrownBy(() -> codec.decodeInitiated(json)).isInstanceOf(InvalidPaymentEventException.class);
    }

    @Test
    void creditAddsAndDebitSubtracts() {
        assertThat(Direction.CREDIT.signed(300)).isEqualTo(300);
        assertThat(Direction.DEBIT.signed(300)).isEqualTo(-300);
    }
}
