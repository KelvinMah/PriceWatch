package com.pricewatch.alert;

import com.pricewatch.domain.Alert;
import com.pricewatch.domain.Product;
import com.pricewatch.domain.Watch;
import com.pricewatch.dto.AlertMessage;
import com.pricewatch.repository.ProductRepository;
import com.pricewatch.repository.WatchRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Safety net for the after-commit publish: re-publishes alerts that are still PENDING a few
 * minutes after creation (e.g. the broker was down at commit time). The consumer's SENT check
 * keeps this idempotent.
 */
@Component
public class PendingAlertSweeper {

    private static final Logger log = LoggerFactory.getLogger(PendingAlertSweeper.class);

    private final JdbcTemplate jdbc;
    private final WatchRepository watches;
    private final ProductRepository products;
    private final com.pricewatch.repository.AlertRepository alerts;
    private final AlertPublisher publisher;

    public PendingAlertSweeper(JdbcTemplate jdbc, WatchRepository watches, ProductRepository products,
                               com.pricewatch.repository.AlertRepository alerts, AlertPublisher publisher) {
        this.jdbc = jdbc;
        this.watches = watches;
        this.products = products;
        this.alerts = alerts;
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "PT2M", initialDelayString = "PT1M")
    public void sweep() {
        List<Long> stale = jdbc.queryForList("""
                SELECT id FROM alerts
                WHERE status = 'PENDING' AND created_at < (UTC_TIMESTAMP(3) - INTERVAL 5 MINUTE)
                ORDER BY created_at LIMIT 500
                """, Long.class);
        if (stale.isEmpty()) {
            return;
        }
        log.info("Re-publishing {} pending alerts", stale.size());
        for (Alert a : alerts.findAllById(stale)) {
            Watch w = watches.findById(a.getWatchId()).orElse(null);
            Product p = products.findById(a.getProductId()).orElse(null);
            if (w == null || p == null) {
                continue;
            }
            publisher.publish(new AlertMessage(a.getId(), w.getEmail(), p.getId(), p.getName(), p.getUrl(),
                    p.getCurrency(), a.getType(), a.getOldPrice(), a.getNewPrice(), a.getMessage()));
        }
    }
}
