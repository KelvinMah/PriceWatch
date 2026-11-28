package com.pricewatch.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "price_records")
public class PriceRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "product_id", nullable = false)
    private Long productId;

    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal price;

    @Column(name = "in_stock", nullable = false)
    private boolean inStock;

    @Column(name = "observed_at", nullable = false)
    private Instant observedAt;

    @Column(name = "event_id", nullable = false, unique = true)
    private String eventId;

    protected PriceRecord() {}

    public Long getId() { return id; }
    public Long getProductId() { return productId; }
    public BigDecimal getPrice() { return price; }
    public boolean isInStock() { return inStock; }
    public Instant getObservedAt() { return observedAt; }
    public String getEventId() { return eventId; }
}
