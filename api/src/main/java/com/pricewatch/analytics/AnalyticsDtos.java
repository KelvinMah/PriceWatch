package com.pricewatch.analytics;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;

public final class AnalyticsDtos {

    private AnalyticsDtos() {}

    public record ProductStats(Long productId, long recordCount, BigDecimal allTimeLow, Instant allTimeLowAt,
                               BigDecimal allTimeHigh, BigDecimal avgPrice30d, BigDecimal minPrice30d,
                               BigDecimal avgPrice7d, BigDecimal trendPct7dVs30d, String trendLabel,
                               boolean atHistoricalLow, Instant computedAt) {}

    public record Deal(Long productId, String name, String retailer, String category, String currency,
                       BigDecimal currentPrice, BigDecimal allTimeLow, BigDecimal avgPrice30d,
                       BigDecimal discountVs30dPct, boolean atHistoricalLow, String trendLabel) {}

    public record DailyPoint(LocalDate day, BigDecimal min, BigDecimal max, BigDecimal avg, BigDecimal close) {}

    public record CategoryPoint(LocalDate day, BigDecimal avgPrice, int productCount) {}

    public record Overview(long retailers, long products, long priceRecords, long activeWatches,
                           long alertsSent, long outOfStock, Instant statsComputedAt) {}
}
