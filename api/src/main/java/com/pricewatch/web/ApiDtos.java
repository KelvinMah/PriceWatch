package com.pricewatch.web;

import com.pricewatch.domain.Alert;
import com.pricewatch.domain.PriceRecord;
import com.pricewatch.domain.Product;
import com.pricewatch.domain.Watch;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/** Request/response shapes for the REST API. */
public final class ApiDtos {

    private ApiDtos() {}

    public record ProductDto(Long id, String retailer, String retailerName, String sku, String name,
                             String category, String url, String currency, BigDecimal currentPrice,
                             boolean inStock, Instant lastSeenAt) {
        public static ProductDto from(Product p) {
            return new ProductDto(p.getId(), p.getRetailer().getCode(), p.getRetailer().getName(),
                    p.getExternalSku(), p.getName(), p.getCategory(), p.getUrl(), p.getCurrency(),
                    p.getCurrentPrice(), p.isInStock(), p.getLastSeenAt());
        }
    }

    public record PricePointDto(BigDecimal price, boolean inStock, Instant observedAt) {
        public static PricePointDto from(PriceRecord r) {
            return new PricePointDto(r.getPrice(), r.isInStock(), r.getObservedAt());
        }
    }

    public record WatchRequest(
            @NotNull Long productId,
            @NotBlank @Email String email,
            @DecimalMin(value = "0.00") BigDecimal targetPrice,
            Boolean notifyRestock) {}

    public record WatchDto(Long id, Long productId, String email, BigDecimal targetPrice,
                           boolean notifyRestock, boolean active, Instant lastAlertedAt, Instant createdAt) {
        public static WatchDto from(Watch w) {
            return new WatchDto(w.getId(), w.getProductId(), w.getEmail(), w.getTargetPrice(),
                    w.isNotifyRestock(), w.isActive(), w.getLastAlertedAt(), w.getCreatedAt());
        }
    }

    public record AlertDto(Long id, Long watchId, Long productId, String type, BigDecimal oldPrice,
                           BigDecimal newPrice, String message, String status, Instant createdAt, Instant sentAt) {
        public static AlertDto from(Alert a) {
            return new AlertDto(a.getId(), a.getWatchId(), a.getProductId(), a.getType().name(),
                    a.getOldPrice(), a.getNewPrice(), a.getMessage(), a.getStatus().name(),
                    a.getCreatedAt(), a.getSentAt());
        }
    }

    public record PageResponse<T>(List<T> items, int page, int size, long total) {}

    public record ErrorResponse(int status, String error, String message, Instant timestamp) {}
}
