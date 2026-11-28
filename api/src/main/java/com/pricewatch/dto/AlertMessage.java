package com.pricewatch.dto;

import com.pricewatch.domain.AlertType;

import java.math.BigDecimal;

/** Payload published to the {@code price-alerts} topic after an alert row is committed. */
public record AlertMessage(
        Long alertId,
        String email,
        Long productId,
        String productName,
        String productUrl,
        String currency,
        AlertType type,
        BigDecimal oldPrice,
        BigDecimal newPrice,
        String message) {
}
