package com.pricewatch.ingest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pricewatch.dto.PriceEvent;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

/** Parses and validates raw Kafka payloads. Any failure here is permanent (non-retryable). */
@Component
public class PriceEventParser {

    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);
    private static final BigDecimal MAX_PRICE = new BigDecimal("9999999999.99");

    private final ObjectMapper mapper;
    private final Clock clock;

    public PriceEventParser(ObjectMapper mapper, Clock clock) {
        this.mapper = mapper;
        this.clock = clock;
    }

    public PriceEvent parse(String json) {
        if (json == null || json.isBlank()) {
            throw new InvalidPriceEventException("Empty payload");
        }
        PriceEvent e;
        try {
            e = mapper.readValue(json, PriceEvent.class);
        } catch (JsonProcessingException ex) {
            throw new InvalidPriceEventException("Malformed JSON: " + ex.getOriginalMessage(), ex);
        }
        validate(e);
        return normalize(e);
    }

    void validate(PriceEvent e) {
        require(notBlank(e.eventId()) && e.eventId().length() <= 64, "eventId missing or longer than 64 chars");
        require(notBlank(e.retailer()) && e.retailer().length() <= 64, "retailer missing or too long");
        require(notBlank(e.sku()) && e.sku().length() <= 128, "sku missing or too long");
        require(notBlank(e.name()), "name missing");
        require(e.price() != null, "price missing");
        require(e.price().signum() >= 0, "price must be non-negative");
        require(e.price().compareTo(MAX_PRICE) <= 0, "price out of range");
        require(e.observedAt() != null, "observedAt missing");
        require(!e.observedAt().isAfter(Instant.now(clock).plus(MAX_CLOCK_SKEW)), "observedAt is in the future");
        require(e.currency() == null || e.currency().length() == 3, "currency must be ISO-4217 (3 letters)");
    }

    private PriceEvent normalize(PriceEvent e) {
        String name = e.name().length() > 512 ? e.name().substring(0, 512) : e.name();
        String url = e.url() != null && e.url().length() > 1024 ? null : e.url();
        return new PriceEvent(
                e.eventId(),
                e.retailer().trim().toLowerCase(),
                notBlank(e.retailerName()) ? e.retailerName() : e.retailer(),
                e.sku().trim(),
                name,
                e.category(),
                url,
                e.currency() == null ? "CAD" : e.currency().toUpperCase(),
                e.price().setScale(2, java.math.RoundingMode.HALF_UP),
                e.inStock() == null ? Boolean.TRUE : e.inStock(),
                e.observedAt());
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }

    private static void require(boolean cond, String msg) {
        if (!cond) {
            throw new InvalidPriceEventException(msg);
        }
    }
}
