package com.pricewatch.alert;

import com.pricewatch.domain.AlertType;
import com.pricewatch.domain.Watch;
import com.pricewatch.dto.PriceChange;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/**
 * Pure decision logic: given a watch and a product state change, should we alert?
 *
 * <ul>
 *   <li>RESTOCK — product went from out of stock to in stock and the watch opted in.</li>
 *   <li>TARGET_REACHED — watch has a target price and the new price is at or below it.</li>
 *   <li>PRICE_DROP — no target; price fell by at least {@code minDropPercent}.</li>
 * </ul>
 *
 * Price alerts are rate-limited per watch: within the cooldown window we only alert again
 * if the price has fallen below the last price we alerted on.
 */
public class AlertEvaluator {

    private final double minDropPercent;
    private final Duration cooldown;

    public AlertEvaluator(double minDropPercent, Duration cooldown) {
        this.minDropPercent = minDropPercent;
        this.cooldown = cooldown;
    }

    public Optional<AlertDecision> evaluate(Watch watch, PriceChange change, Instant now) {
        if (!watch.isActive()) {
            return Optional.empty();
        }

        if (change.restocked()) {
            if (!watch.isNotifyRestock()) {
                return Optional.empty();
            }
            return Optional.of(new AlertDecision(AlertType.RESTOCK,
                    "%s is back in stock at %s".formatted(change.productName(), money(change, change.newPrice()))));
        }

        if (!change.newInStock() || !change.priceDropped()) {
            return Optional.empty();
        }

        if (inCooldown(watch, change.newPrice(), now)) {
            return Optional.empty();
        }

        BigDecimal oldPrice = change.oldPrice();
        BigDecimal newPrice = change.newPrice();

        if (watch.getTargetPrice() != null) {
            if (newPrice.compareTo(watch.getTargetPrice()) <= 0) {
                return Optional.of(new AlertDecision(AlertType.TARGET_REACHED,
                        "%s hit your target: now %s (target %s, was %s)".formatted(
                                change.productName(), money(change, newPrice),
                                money(change, watch.getTargetPrice()), money(change, oldPrice))));
            }
            return Optional.empty();
        }

        double dropPct = dropPercent(oldPrice, newPrice);
        if (dropPct + 1e-9 >= minDropPercent) {
            return Optional.of(new AlertDecision(AlertType.PRICE_DROP,
                    "%s dropped %.1f%%: %s -> %s".formatted(
                            change.productName(), dropPct, money(change, oldPrice), money(change, newPrice))));
        }
        return Optional.empty();
    }

    private boolean inCooldown(Watch watch, BigDecimal newPrice, Instant now) {
        if (watch.getLastAlertedAt() == null) {
            return false;
        }
        boolean withinWindow = watch.getLastAlertedAt().plus(cooldown).isAfter(now);
        boolean notLowerThanLastAlert = watch.getLastAlertPrice() == null
                || newPrice.compareTo(watch.getLastAlertPrice()) >= 0;
        return withinWindow && notLowerThanLastAlert;
    }

    static double dropPercent(BigDecimal oldPrice, BigDecimal newPrice) {
        if (oldPrice.signum() == 0) {
            return 0;
        }
        return oldPrice.subtract(newPrice)
                .multiply(BigDecimal.valueOf(100))
                .divide(oldPrice, 4, RoundingMode.HALF_UP)
                .doubleValue();
    }

    private static String money(PriceChange c, BigDecimal amount) {
        return "%s %s".formatted(c.currency(), amount.setScale(2, RoundingMode.HALF_UP).toPlainString());
    }
}
