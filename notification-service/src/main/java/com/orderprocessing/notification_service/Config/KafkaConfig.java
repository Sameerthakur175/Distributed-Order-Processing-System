package com.orderprocessing.notification_service.Config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@Slf4j
public class KafkaConfig {

    @Bean
    public CommonErrorHandler kafkaErrorHandler(
            KafkaOperations<String, Object> kafkaOperations) {


        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaOperations);


        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(1000L, 3)
        );

        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Kafka retry attempt {} for topic={} key={}: {}",
                        deliveryAttempt,
                        ((ConsumerRecord<?, ?>) record).topic(),
                        ((ConsumerRecord<?, ?>) record).key(),
                        ex.getMessage())
        );

        log.info("Kafka DefaultErrorHandler configured with DLT support (3 retries, 1s interval)");
        return errorHandler;
    }
}
