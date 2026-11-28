package com.pricewatch.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

/** A user's subscription to price-drop and/or restock alerts for one product. */
@Entity
@Table(name = "watches")
public class Watch {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "product_id", nullable = false)
    private Long productId;

    @Column(nullable = false)
    private String email;

    /** Alert when price is at or below this. Null means "alert on any significant drop". */
    @Column(name = "target_price", precision = 12, scale = 2)
    private BigDecimal targetPrice;

    @Column(name = "notify_restock", nullable = false)
    private boolean notifyRestock = true;

    @Column(nullable = false)
    private boolean active = true;

    @Column(name = "last_alerted_at")
    private Instant lastAlertedAt;

    @Column(name = "last_alert_price", precision = 12, scale = 2)
    private BigDecimal lastAlertPrice;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected Watch() {}

    public Watch(Long productId, String email, BigDecimal targetPrice, boolean notifyRestock) {
        this.productId = productId;
        this.email = email;
        this.targetPrice = targetPrice;
        this.notifyRestock = notifyRestock;
        this.createdAt = Instant.now();
    }

    public void recordAlert(BigDecimal price, Instant at) {
        this.lastAlertedAt = at;
        if (price != null) {
            this.lastAlertPrice = price;
        }
    }

    public void update(BigDecimal targetPrice, boolean notifyRestock) {
        this.targetPrice = targetPrice;
        this.notifyRestock = notifyRestock;
        this.active = true;
    }

    public void deactivate() { this.active = false; }

    public Long getId() { return id; }
    public Long getProductId() { return productId; }
    public String getEmail() { return email; }
    public BigDecimal getTargetPrice() { return targetPrice; }
    public boolean isNotifyRestock() { return notifyRestock; }
    public boolean isActive() { return active; }
    public Instant getLastAlertedAt() { return lastAlertedAt; }
    public BigDecimal getLastAlertPrice() { return lastAlertPrice; }
    public Instant getCreatedAt() { return createdAt; }
}
