package com.pricewatch.ingest;

import com.pricewatch.alert.AlertService;
import com.pricewatch.dto.PriceChange;
import com.pricewatch.dto.PriceEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Applies a single price observation atomically.
 *
 * <p>Exactly-once effect on top of Kafka's at-least-once delivery: the first statement in the
 * transaction claims the event id in {@code processed_events}. A redelivered event finds the row
 * already present and becomes a no-op. If the transaction fails, the claim rolls back with it, so
 * the retry can process the event again.
 *
 * <p>The hot path uses plain JDBC with MySQL upserts rather than JPA find-then-insert, which keeps
 * it race-free when several consumer threads see a brand-new product at the same time.
 */
@Service
public class IngestionService {

    private final JdbcTemplate jdbc;
    private final AlertService alertService;
    private final Map<String, Long> retailerIdCache = new ConcurrentHashMap<>();

    public IngestionService(JdbcTemplate jdbc, AlertService alertService) {
        this.jdbc = jdbc;
        this.alertService = alertService;
    }

    @Transactional
    public IngestResult ingest(PriceEvent e) {
        // 1. Idempotency claim. A concurrent duplicate blocks on the PK lock until we commit, then sees 0 rows.
        int claimed = jdbc.update("INSERT IGNORE INTO processed_events (event_id) VALUES (?)", e.eventId());
        if (claimed == 0) {
            return IngestResult.DUPLICATE;
        }

        long retailerId = resolveRetailer(e.retailer(), e.retailerName());
        long productId = upsertProduct(retailerId, e);

        // 2. Lock the product row so state transitions for one product are serialized.
        ProductState before = jdbc.queryForObject(
                "SELECT current_price, in_stock, last_seen_at FROM products WHERE id = ? FOR UPDATE",
                (rs, i) -> new ProductState(
                        rs.getBigDecimal(1),
                        rs.getBoolean(2),
                        rs.getTimestamp(3) == null ? null : rs.getTimestamp(3).toInstant()),
                productId);

        Timestamp observedAt = Timestamp.from(e.observedAt());
        jdbc.update("""
                INSERT INTO price_records (product_id, price, in_stock, observed_at, event_id)
                VALUES (?, ?, ?, ?, ?)
                """, productId, e.price(), e.inStock(), observedAt, e.eventId());

        // 3. Out-of-order event: keep it in history but never move current state backwards.
        if (before.lastSeenAt() != null && e.observedAt().isBefore(before.lastSeenAt())) {
            return IngestResult.STORED_OUT_OF_ORDER;
        }

        jdbc.update("UPDATE products SET current_price = ?, in_stock = ?, last_seen_at = ? WHERE id = ?",
                e.price(), e.inStock(), observedAt, productId);

        boolean isFirstObservation = before.lastSeenAt() == null;
        boolean priceChanged = before.price() == null || before.price().compareTo(e.price()) != 0;
        boolean stockChanged = before.inStock() != e.inStock();

        if (!isFirstObservation && (priceChanged || stockChanged)) {
            alertService.onPriceChange(new PriceChange(
                    productId, e.name(), e.url(), e.currency(),
                    before.price(), e.price(),
                    before.inStock(), e.inStock(),
                    e.observedAt()));
        }
        return IngestResult.APPLIED;
    }

    private long resolveRetailer(String code, String name) {
        Long cached = retailerIdCache.get(code);
        if (cached != null) {
            return cached;
        }
        jdbc.update("""
                INSERT INTO retailers (code, name) VALUES (?, ?)
                ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)
                """, code, name);
        Long id = jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
        // Only cache once the row is durable; a rolled-back insert must not leave a dangling id behind.
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    retailerIdCache.put(code, id);
                }
            });
        } else {
            retailerIdCache.put(code, id);
        }
        return id;
    }

    private long upsertProduct(long retailerId, PriceEvent e) {
        jdbc.update("""
                INSERT INTO products (retailer_id, external_sku, name, category, url, currency)
                VALUES (?, ?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE
                    id = LAST_INSERT_ID(id),
                    name = VALUES(name),
                    category = COALESCE(VALUES(category), category),
                    url = COALESCE(VALUES(url), url)
                """, retailerId, e.sku(), e.name(), e.category(), e.url(), e.currency());
        return jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
    }

    /** Clears the retailer cache (used by tests). */
    void clearCache() {
        retailerIdCache.clear();
    }

    record ProductState(BigDecimal price, boolean inStock, Instant lastSeenAt) {}
}
