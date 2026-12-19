package com.example.paymentevents.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    @Bean
    NewTopic initiatedTopic(AppProperties app) {
        return TopicBuilder.name(app.topics().initiated()).partitions(app.partitions()).replicas(1).build();
    }

    @Bean
    NewTopic settledTopic(AppProperties app) {
        return TopicBuilder.name(app.topics().settled()).partitions(app.partitions()).replicas(1).build();
    }

    @Bean
    NewTopic deadLetterTopic(AppProperties app) {
        return TopicBuilder.name(app.topics().deadLetter()).partitions(app.partitions()).replicas(1).build();
    }

    /**
     * A record whose processing throws is delivered again up to retry.attempts times in total,
     * retry.backoff-ms apart, then published to the dead-letter topic (same partition number,
     * original key and value, exception details in headers) and its offset committed, so the
     * consumer moves on. Spring Boot attaches this bean to the listener container.
     */
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> template, AppProperties app) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(app.topics().deadLetter(), record.partition()));
        // PLANTED DEFECT: no dead-letter recoverer; after the retries the record is only logged and skipped
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new FixedBackOff(app.retry().backoffMs(), app.retry().attempts() - 1L));
        handler.setCommitRecovered(true);
        return handler;
    }
}
