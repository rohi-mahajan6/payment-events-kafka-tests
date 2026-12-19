package com.example.paymentevents.payment;

import com.example.paymentevents.events.Direction;
import com.example.paymentevents.events.PaymentInitiated;
import com.example.paymentevents.ledger.LedgerRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** HTTP entry point for manual runs: POST a payment, GET an account balance. */
@RestController
public class PaymentController {

    public record PaymentRequest(String accountId, Direction direction, long amountMinor, String currency) {
    }

    public record BalanceResponse(String accountId, long balanceMinor) {
    }

    private final PaymentProducer producer;
    private final LedgerRepository ledger;

    public PaymentController(PaymentProducer producer, LedgerRepository ledger) {
        this.producer = producer;
        this.ledger = ledger;
    }

    @PostMapping("/payments")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PaymentInitiated initiate(@RequestBody PaymentRequest request) {
        return producer.initiate(request.accountId(), request.direction(), request.amountMinor(), request.currency());
    }

    @GetMapping("/accounts/{accountId}")
    public ResponseEntity<BalanceResponse> balance(@PathVariable String accountId) {
        return ledger.balance(accountId)
                .map(b -> ResponseEntity.ok(new BalanceResponse(accountId, b)))
                .orElse(ResponseEntity.notFound().build());
    }
}
