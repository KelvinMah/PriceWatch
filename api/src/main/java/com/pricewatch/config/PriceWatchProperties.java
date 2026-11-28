package com.pricewatch.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pricewatch")
public record PriceWatchProperties(Topics topics, Ingest ingest, Alerts alerts) {

    public record Topics(String priceEvents, String priceEventsDlt, String alerts) {}

    public record Ingest(int concurrency, Retry retry) {}

    public record Retry(long initialIntervalMs, double multiplier, int maxAttempts) {}

    public record Alerts(double minDropPercent, long cooldownHours, String mailFrom, boolean mailEnabled) {}
}
