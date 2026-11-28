package com.pricewatch.dto;

import java.math.BigDecimal;
import java.time.Instant;

/** State transition of a product, produced by ingestion and consumed by alert evaluation. */
public record PriceChange(
        Long productId,
        String productName,
        String productUrl,
        String currency,
        BigDecimal oldPrice,
        BigDecimal newPrice,
        boolean oldInStock,
        boolean newInStock,
        Instant observedAt) {

    public boolean priceDropped() {
        return oldPrice != null && newPrice != null && newPrice.compareTo(oldPrice) < 0;
    }

    public boolean restocked() {
        return !oldInStock && newInStock;
    }
}
