package com.pricewatch.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pricewatch.dto.PriceEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PriceEventParserTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-09-01T12:00:00Z"), ZoneOffset.UTC);
    private final PriceEventParser parser =
            new PriceEventParser(new ObjectMapper().registerModule(new JavaTimeModule()), clock);

    private static String json(String price, String observedAt) {
        return """
                {"eventId":"abc123","retailer":"MockMart","sku":"SKU-1","name":"Kettle",
                 "category":"kitchen","price":%s,"inStock":true,"observedAt":"%s"}
                """.formatted(price, observedAt);
    }

    @Test
    void parsesAndNormalizes() {
        PriceEvent e = parser.parse(json("19.999", "2026-09-01T11:00:00Z"));
        assertThat(e.retailer()).isEqualTo("mockmart");
        assertThat(e.currency()).isEqualTo("CAD");
        assertThat(e.price()).isEqualByComparingTo(new BigDecimal("20.00"));
        assertThat(e.inStock()).isTrue();
    }

    @Test
    void rejectsMalformedJson() {
        assertThatThrownBy(() -> parser.parse("{not json")).isInstanceOf(InvalidPriceEventException.class);
    }

    @Test
    void rejectsNegativePrice() {
        assertThatThrownBy(() -> parser.parse(json("-1", "2026-09-01T11:00:00Z")))
                .isInstanceOf(InvalidPriceEventException.class).hasMessageContaining("non-negative");
    }

    @Test
    void rejectsFutureTimestamp() {
        assertThatThrownBy(() -> parser.parse(json("10", "2026-09-02T00:00:00Z")))
                .isInstanceOf(InvalidPriceEventException.class).hasMessageContaining("future");
    }

    @Test
    void rejectsMissingFields() {
        assertThatThrownBy(() -> parser.parse("{\"eventId\":\"x\"}")).isInstanceOf(InvalidPriceEventException.class);
    }
}
