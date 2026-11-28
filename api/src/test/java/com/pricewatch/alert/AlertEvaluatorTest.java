package com.pricewatch.alert;

import com.pricewatch.domain.AlertType;
import com.pricewatch.domain.Watch;
import com.pricewatch.dto.PriceChange;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class AlertEvaluatorTest {

    private static final Instant NOW = Instant.parse("2026-09-01T12:00:00Z");
    private final AlertEvaluator evaluator = new AlertEvaluator(5.0, Duration.ofHours(12));

    private static PriceChange change(String oldP, String newP, boolean oldStock, boolean newStock) {
        return new PriceChange(1L, "Widget", "https://shop/widget", "CAD",
                oldP == null ? null : new BigDecimal(oldP), new BigDecimal(newP), oldStock, newStock, NOW);
    }

    private static Watch watch(String target, boolean restock) {
        return new Watch(1L, "a@b.com", target == null ? null : new BigDecimal(target), restock);
    }

    @Test
    void alertsOnDropAboveThreshold() {
        Optional<AlertDecision> d = evaluator.evaluate(watch(null, true), change("100.00", "90.00", true, true), NOW);
        assertThat(d).isPresent();
        assertThat(d.get().type()).isEqualTo(AlertType.PRICE_DROP);
        assertThat(d.get().message()).contains("10.0%");
    }

    @Test
    void exactThresholdCounts() {
        assertThat(evaluator.evaluate(watch(null, true), change("100.00", "95.00", true, true), NOW)).isPresent();
    }

    @Test
    void ignoresSmallDrop() {
        assertThat(evaluator.evaluate(watch(null, true), change("100.00", "97.00", true, true), NOW)).isEmpty();
    }

    @Test
    void ignoresPriceIncrease() {
        assertThat(evaluator.evaluate(watch(null, true), change("100.00", "120.00", true, true), NOW)).isEmpty();
    }

    @Test
    void targetPriceReached() {
        Optional<AlertDecision> d = evaluator.evaluate(watch("80.00", true), change("85.00", "79.99", true, true), NOW);
        assertThat(d).map(AlertDecision::type).contains(AlertType.TARGET_REACHED);
    }

    @Test
    void targetNotReachedEvenWithBigDrop() {
        assertThat(evaluator.evaluate(watch("50.00", true), change("100.00", "60.00", true, true), NOW)).isEmpty();
    }

    @Test
    void restockAlert() {
        Optional<AlertDecision> d = evaluator.evaluate(watch(null, true), change("100.00", "100.00", false, true), NOW);
        assertThat(d).map(AlertDecision::type).contains(AlertType.RESTOCK);
    }

    @Test
    void restockRespectsOptOut() {
        assertThat(evaluator.evaluate(watch(null, false), change("100.00", "100.00", false, true), NOW)).isEmpty();
    }

    @Test
    void noPriceAlertWhileOutOfStock() {
        assertThat(evaluator.evaluate(watch(null, true), change("100.00", "50.00", true, false), NOW)).isEmpty();
    }

    @Test
    void cooldownSuppressesRepeatAtSamePrice() {
        Watch w = watch(null, true);
        w.recordAlert(new BigDecimal("90.00"), NOW.minus(Duration.ofHours(1)));
        assertThat(evaluator.evaluate(w, change("100.00", "90.00", true, true), NOW)).isEmpty();
    }

    @Test
    void cooldownAllowsFurtherDrop() {
        Watch w = watch(null, true);
        w.recordAlert(new BigDecimal("90.00"), NOW.minus(Duration.ofHours(1)));
        assertThat(evaluator.evaluate(w, change("90.00", "80.00", true, true), NOW)).isPresent();
    }

    @Test
    void cooldownExpires() {
        Watch w = watch(null, true);
        w.recordAlert(new BigDecimal("90.00"), NOW.minus(Duration.ofHours(13)));
        assertThat(evaluator.evaluate(w, change("100.00", "90.00", true, true), NOW)).isPresent();
    }

    @Test
    void inactiveWatchNeverAlerts() {
        Watch w = watch(null, true);
        w.deactivate();
        assertThat(evaluator.evaluate(w, change("100.00", "10.00", true, true), NOW)).isEmpty();
    }
}
