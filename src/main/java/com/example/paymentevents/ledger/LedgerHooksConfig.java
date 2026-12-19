package com.example.paymentevents.ledger;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class LedgerHooksConfig {

    @Bean
    @ConditionalOnMissingBean
    LedgerHooks ledgerHooks() {
        return new LedgerHooks() {
        };
    }
}
