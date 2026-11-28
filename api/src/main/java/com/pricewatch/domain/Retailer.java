package com.pricewatch.domain;

import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "retailers")
public class Retailer {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true, length = 64)
    private String code;

    @Column(nullable = false)
    private String name;

    @Column(name = "base_url")
    private String baseUrl;

    @Column(name = "created_at", insertable = false, updatable = false)
    private Instant createdAt;

    protected Retailer() {}

    public Long getId() { return id; }
    public String getCode() { return code; }
    public String getName() { return name; }
    public String getBaseUrl() { return baseUrl; }
    public Instant getCreatedAt() { return createdAt; }
}
