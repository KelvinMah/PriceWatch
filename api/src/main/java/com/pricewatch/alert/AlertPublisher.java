package com.pricewatch.alert;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pricewatch.config.PriceWatchProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Hands committed alerts to Kafka asynchronously so notification latency (and any broker hiccup)
 * never slows down ingestion. Alerts that fail to publish stay PENDING in MySQL and are picked up
 * by {@link PendingAlertSweeper}.
 */
@Component
public class AlertPublisher {

    private static final Logger log = LoggerFactory.getLogger(AlertPublisher.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final String topic;

    public AlertPublisher(KafkaTemplate<String, String> kafka, ObjectMapper mapper, PriceWatchProperties props) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = props.topics().alerts();
    }

    @Async("alertExecutor")
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onAlertCreated(AlertCreatedEvent event) {
        publish(event.message());
    }

    public void publish(com.pricewatch.dto.AlertMessage message) {
        try {
            String json = mapper.writeValueAsString(message);
            kafka.send(topic, String.valueOf(message.alertId()), json)
                    .whenComplete((res, ex) -> {
                        if (ex != null) {
                            log.warn("Failed to publish alert {}: {}", message.alertId(), ex.getMessage());
                        }
                    });
        } catch (JsonProcessingException e) {
            log.error("Could not serialize alert {}", message.alertId(), e);
        }
    }
}
