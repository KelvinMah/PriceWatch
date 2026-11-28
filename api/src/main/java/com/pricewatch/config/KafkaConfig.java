package com.pricewatch.config;

import com.pricewatch.ingest.InvalidPriceEventException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import com.fasterxml.jackson.core.JsonProcessingException;

/**
 * Kafka topology and the retry / dead-letter policy for ingestion.
 *
 * Transient failures (DB deadlock, connection blip) are retried in-place with exponential
 * backoff. Poison messages (unparseable JSON, failed validation) skip retries and go straight
 * to the dead-letter topic so a single bad record never blocks a partition.
 */
@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    private final PriceWatchProperties props;

    public KafkaConfig(PriceWatchProperties props) {
        this.props = props;
    }

    @Bean
    public NewTopic priceEventsTopic() {
        // Keyed by retailer:sku so every event for a product lands on the same partition (ordered).
        return TopicBuilder.name(props.topics().priceEvents()).partitions(6).replicas(1).build();
    }

    @Bean
    public NewTopic priceEventsDltTopic() {
        return TopicBuilder.name(props.topics().priceEventsDlt()).partitions(6).replicas(1).build();
    }

    @Bean
    public NewTopic alertsTopic() {
        return TopicBuilder.name(props.topics().alerts()).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic alertsDltTopic() {
        return TopicBuilder.name(props.topics().alerts() + ".DLT").partitions(3).replicas(1).build();
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        // Each source topic gets its own dead-letter topic: price-events -> price-events.DLT, etc.
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> {
                    String dlt = record.topic() + ".DLT";
                    log.warn("Sending record key={} offset={} to {}: {}",
                            record.key(), record.offset(), dlt, ex.getMessage());
                    return new TopicPartition(dlt, record.partition());
                });

        PriceWatchProperties.Retry retry = props.ingest().retry();
        // maxAttempts includes the first delivery
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.maxAttempts() - 1);
        backOff.setInitialInterval(retry.initialIntervalMs());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(30_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(
                InvalidPriceEventException.class,
                JsonProcessingException.class,
                DeserializationException.class);
        handler.setRetryListeners((record, ex, attempt) ->
                log.info("Retry attempt {} for key={} offset={}: {}",
                        attempt, record.key(), record.offset(), ex.getMessage()));
        return handler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setConcurrency(props.ingest().concurrency());
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
