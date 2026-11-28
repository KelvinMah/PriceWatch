package com.pricewatch.domain;

import jakarta.persistence.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "products")
public class Product {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "retailer_id")
    private Retailer retailer;

    @Column(name = "external_sku", nullable = false)
    private String externalSku;

    @Column(nullable = false)
    private String name;

    private String category;

    private String url;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(name = "current_price", precision = 12, scale = 2)
    private BigDecimal currentPrice;

    @Column(name = "in_stock", nullable = false)
    private boolean inStock;

    @Column(name = "last_seen_at")
    private Instant lastSeenAt;

    @Column(name = "created_at", insertable = false, updatable = false)
    private Instant createdAt;

    protected Product() {}

    public Long getId() { return id; }
    public Retailer getRetailer() { return retailer; }
    public String getExternalSku() { return externalSku; }
    public String getName() { return name; }
    public String getCategory() { return category; }
    public String getUrl() { return url; }
    public String getCurrency() { return currency; }
    public BigDecimal getCurrentPrice() { return currentPrice; }
    public boolean isInStock() { return inStock; }
    public Instant getLastSeenAt() { return lastSeenAt; }
    public Instant getCreatedAt() { return createdAt; }
}
