package com.example.paymentevents.it;

import com.example.paymentevents.PaymentEventsApplication;
import com.example.paymentevents.ledger.LedgerHooks;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.SpringApplication;
import org.springframework.context.support.GenericApplicationContext;

/**
 * The ledger app as a separate process for RealProcessKillIT. The test starts it with
 * ProcessBuilder and kills it with destroyForcibly (SIGKILL on Linux): no shutdown hook,
 * no consumer close, no offset commit on the way out.
 *
 * -Dledger.slow-ms=N sleeps N ms before each record, so the kill lands while records
 * fetched by a poll are still waiting to be written.
 */
public final class LedgerProcessMain {

    private LedgerProcessMain() {
    }

    public static void main(String[] args) {
        long slowMs = Long.getLong("ledger.slow-ms", 0);
        SpringApplication app = new SpringApplication(PaymentEventsApplication.class);
        app.addInitializers(ctx -> ((GenericApplicationContext) ctx).registerBean(LedgerHooks.class, () -> new LedgerHooks() {
            @Override
            public void beforeProcess(ConsumerRecord<String, String> record) {
                if (slowMs > 0) {
                    try {
                        Thread.sleep(slowMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }));
        app.run(args);
    }
}
