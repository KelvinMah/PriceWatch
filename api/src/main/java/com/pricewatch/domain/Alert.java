package com.pricewatch.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "alerts")
public class Alert {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "watch_id", nullable = false)
    private Long watchId;

    @Column(name = "product_id", nullable = false)
    private Long productId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private AlertType type;

    @Column(name = "old_price", precision = 12, scale = 2)
    private BigDecimal oldPrice;

    @Column(name = "new_price", precision = 12, scale = 2)
    private BigDecimal newPrice;

    @Column(nullable = false, length = 1024)
    private String message;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 16)
    private AlertStatus status = AlertStatus.PENDING;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "sent_at")
    private Instant sentAt;

    protected Alert() {}

    public Alert(Long watchId, Long productId, AlertType type, BigDecimal oldPrice,
                 BigDecimal newPrice, String message, Instant createdAt) {
        this.watchId = watchId;
        this.productId = productId;
        this.type = type;
        this.oldPrice = oldPrice;
        this.newPrice = newPrice;
        this.message = message;
        this.createdAt = createdAt;
    }

    public void markSent(Instant at) {
        this.status = AlertStatus.SENT;
        this.sentAt = at;
    }

    public void markFailed() { this.status = AlertStatus.FAILED; }

    public Long getId() { return id; }
    public Long getWatchId() { return watchId; }
    public Long getProductId() { return productId; }
    public AlertType getType() { return type; }
    public BigDecimal getOldPrice() { return oldPrice; }
    public BigDecimal getNewPrice() { return newPrice; }
    public String getMessage() { return message; }
    public AlertStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getSentAt() { return sentAt; }
}
