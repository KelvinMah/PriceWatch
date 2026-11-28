package com.pricewatch.alert;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pricewatch.domain.Alert;
import com.pricewatch.domain.AlertStatus;
import com.pricewatch.dto.AlertMessage;
import com.pricewatch.repository.AlertRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;

/**
 * Consumes {@code price-alerts} and delivers notifications. Idempotent: an alert already
 * marked SENT is skipped on redelivery.
 */
@Component
public class AlertNotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(AlertNotificationConsumer.class);

    private final ObjectMapper mapper;
    private final AlertRepository alerts;
    private final AlertNotifier notifier;
    private final Clock clock;

    public AlertNotificationConsumer(ObjectMapper mapper, AlertRepository alerts, AlertNotifier notifier, Clock clock) {
        this.mapper = mapper;
        this.alerts = alerts;
        this.notifier = notifier;
        this.clock = clock;
    }

    @KafkaListener(topics = "${pricewatch.topics.alerts}", groupId = "pricewatch-notifier")
    @Transactional
    public void onAlert(ConsumerRecord<String, String> record) throws JsonProcessingException {
        AlertMessage message = mapper.readValue(record.value(), AlertMessage.class);
        Alert alert = alerts.findById(message.alertId()).orElse(null);
        if (alert == null) {
            log.warn("Alert {} not found; skipping", message.alertId());
            return;
        }
        if (alert.getStatus() == AlertStatus.SENT) {
            return;
        }
        notifier.send(message); // throws on SMTP failure -> retried by the error handler, then DLT
        alert.markSent(Instant.now(clock));
    }
}
