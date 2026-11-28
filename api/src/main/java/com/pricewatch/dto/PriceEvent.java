package com.pricewatch.dto;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Wire format of a price observation produced by the Python collectors onto the
 * {@code price-events} topic. {@code eventId} is a deterministic hash computed by the
 * collector so that re-scrapes and producer retries collapse to the same id.
 */
public record PriceEvent(
        String eventId,
        String retailer,
        String retailerName,
        String sku,
        String name,
        String category,
        String url,
        String currency,
        BigDecimal price,
        Boolean inStock,
        Instant observedAt) {
}
