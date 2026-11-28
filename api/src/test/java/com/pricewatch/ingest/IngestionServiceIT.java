package com.pricewatch.ingest;

import com.pricewatch.domain.Alert;
import com.pricewatch.domain.AlertType;
import com.pricewatch.domain.Product;
import com.pricewatch.domain.Watch;
import com.pricewatch.dto.PriceEvent;
import com.pricewatch.repository.AlertRepository;
import com.pricewatch.repository.ProductRepository;
import com.pricewatch.repository.WatchRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end ingestion against real MySQL (Flyway schema) and Kafka. Requires Docker. */
@SpringBootTest
@Testcontainers
class IngestionServiceIT {

    @Container
    @ServiceConnection
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.4");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("pricewatch.alerts.mail-enabled", () -> "false");
    }

    @Autowired IngestionService ingestion;
    @Autowired ProductRepository products;
    @Autowired WatchRepository watches;
    @Autowired AlertRepository alerts;
    @Autowired JdbcTemplate jdbc;

    private static PriceEvent event(String sku, String price, boolean inStock, Instant at) {
        return new PriceEvent(UUID.randomUUID().toString().replace("-", ""), "testmart", "Test Mart", sku,
                "Product " + sku, "electronics", "https://test/" + sku, "CAD", new BigDecimal(price), inStock, at);
    }

    @Test
    void duplicateEventIsIgnored() {
        PriceEvent e = event("DUP-1", "10.00", true, Instant.parse("2026-08-01T00:00:00Z"));
        assertThat(ingestion.ingest(e)).isEqualTo(IngestResult.APPLIED);
        assertThat(ingestion.ingest(e)).isEqualTo(IngestResult.DUPLICATE);
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM price_records WHERE event_id = ?", Long.class, e.eventId());
        assertThat(count).isEqualTo(1);
    }

    @Test
    void outOfOrderEventDoesNotRewindCurrentPrice() {
        ingestion.ingest(event("OOO-1", "50.00", true, Instant.parse("2026-08-02T00:00:00Z")));
        IngestResult r = ingestion.ingest(event("OOO-1", "40.00", true, Instant.parse("2026-08-01T00:00:00Z")));
        assertThat(r).isEqualTo(IngestResult.STORED_OUT_OF_ORDER);
        Product p = products.findByRetailerCodeAndSku("testmart", "OOO-1").orElseThrow();
        assertThat(p.getCurrentPrice()).isEqualByComparingTo("50.00");
    }

    @Test
    void priceDropAndRestockCreateAlerts() {
        ingestion.ingest(event("ALR-1", "100.00", true, Instant.parse("2026-08-01T00:00:00Z")));
        Product p = products.findByRetailerCodeAndSku("testmart", "ALR-1").orElseThrow();
        watches.save(new Watch(p.getId(), "buyer@example.com", null, true));

        ingestion.ingest(event("ALR-1", "80.00", true, Instant.parse("2026-08-02T00:00:00Z")));
        ingestion.ingest(event("ALR-1", "80.00", false, Instant.parse("2026-08-03T00:00:00Z")));
        ingestion.ingest(event("ALR-1", "80.00", true, Instant.parse("2026-08-04T00:00:00Z")));

        List<AlertType> types = alerts.findAll().stream()
                .filter(a -> a.getProductId().equals(p.getId()))
                .map(Alert::getType).toList();
        assertThat(types).containsExactly(AlertType.PRICE_DROP, AlertType.RESTOCK);
    }
}
