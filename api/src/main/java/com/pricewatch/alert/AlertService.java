package com.pricewatch.alert;

import com.pricewatch.config.PriceWatchProperties;
import com.pricewatch.domain.Alert;
import com.pricewatch.domain.Watch;
import com.pricewatch.dto.AlertMessage;
import com.pricewatch.dto.PriceChange;
import com.pricewatch.repository.AlertRepository;
import com.pricewatch.repository.WatchRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Service
public class AlertService {

    private final WatchRepository watches;
    private final AlertRepository alerts;
    private final ApplicationEventPublisher events;
    private final AlertEvaluator evaluator;
    private final Clock clock;
    private final MeterRegistry registry;

    public AlertService(WatchRepository watches, AlertRepository alerts, ApplicationEventPublisher events,
                        PriceWatchProperties props, Clock clock, MeterRegistry registry) {
        this.watches = watches;
        this.alerts = alerts;
        this.events = events;
        this.clock = clock;
        this.registry = registry;
        this.evaluator = new AlertEvaluator(
                props.alerts().minDropPercent(),
                Duration.ofHours(props.alerts().cooldownHours()));
    }

    /**
     * Runs inside the ingestion transaction: alert rows and watch cooldown state commit atomically
     * with the price record, so a retried event can never double-alert.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public int onPriceChange(PriceChange change) {
        List<Watch> active = watches.findActiveForUpdate(change.productId());
        if (active.isEmpty()) {
            return 0;
        }
        Instant now = Instant.now(clock);
        int created = 0;
        for (Watch watch : active) {
            Optional<AlertDecision> decision = evaluator.evaluate(watch, change, now);
            if (decision.isEmpty()) {
                continue;
            }
            AlertDecision d = decision.get();
            Alert alert = alerts.save(new Alert(watch.getId(), change.productId(), d.type(),
                    change.oldPrice(), change.newPrice(), d.message(), now));
            watch.recordAlert(d.type() == com.pricewatch.domain.AlertType.RESTOCK ? null : change.newPrice(), now);

            events.publishEvent(new AlertCreatedEvent(new AlertMessage(
                    alert.getId(), watch.getEmail(), change.productId(), change.productName(),
                    change.productUrl(), change.currency(), d.type(),
                    change.oldPrice(), change.newPrice(), d.message())));
            registry.counter("pricewatch.alerts.created", "type", d.type().name().toLowerCase()).increment();
            created++;
        }
        return created;
    }
}
