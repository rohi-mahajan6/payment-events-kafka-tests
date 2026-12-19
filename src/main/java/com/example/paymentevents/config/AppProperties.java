package com.example.paymentevents.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param topics    topic names
 * @param partitions partitions for each topic the app creates
 * @param retry     how often a failing record is tried before it goes to the dead-letter topic
 */
@ConfigurationProperties("app")
public record AppProperties(Topics topics, int partitions, Retry retry) {

    public record Topics(String initiated, String settled, String deadLetter) {
    }

    /** @param attempts total deliveries of a failing record, the first one included */
    public record Retry(int attempts, long backoffMs) {
    }
}
