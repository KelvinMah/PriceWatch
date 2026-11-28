package com.pricewatch.analytics;

import com.pricewatch.analytics.AnalyticsDtos.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Read side for tables populated by the Spark analytics job (spark/price_analytics.py). */
@Repository
public class AnalyticsRepository {

    private final JdbcTemplate jdbc;

    public AnalyticsRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<ProductStats> statsFor(long productId) {
        List<ProductStats> rows = jdbc.query("SELECT * FROM product_price_stats WHERE product_id = ?",
                (rs, i) -> new ProductStats(
                        rs.getLong("product_id"), rs.getLong("record_count"),
                        rs.getBigDecimal("all_time_low"), instant(rs, "all_time_low_at"),
                        rs.getBigDecimal("all_time_high"), rs.getBigDecimal("avg_price_30d"),
                        rs.getBigDecimal("min_price_30d"), rs.getBigDecimal("avg_price_7d"),
                        rs.getBigDecimal("trend_pct_7d_vs_30d"), rs.getString("trend_label"),
                        rs.getBoolean("is_at_historical_low"), instant(rs, "computed_at")),
                productId);
        return rows.stream().findFirst();
    }

    /**
     * Best current deals: in-stock products ranked by how far the live price sits below the
     * 30-day average. Live price comes from products; baseline comes from Spark output.
     */
    public List<Deal> deals(String category, int limit) {
        String sql = """
                SELECT p.id, p.name, r.code AS retailer, p.category, p.currency, p.current_price,
                       s.all_time_low, s.avg_price_30d, s.trend_label,
                       (p.current_price <= s.all_time_low) AS at_low,
                       ROUND((s.avg_price_30d - p.current_price) / s.avg_price_30d * 100, 2) AS discount
                FROM products p
                JOIN product_price_stats s ON s.product_id = p.id
                JOIN retailers r ON r.id = p.retailer_id
                WHERE p.in_stock = TRUE AND s.avg_price_30d > 0 AND p.current_price < s.avg_price_30d
                """ + (category != null ? " AND p.category = ? " : "") + """
                ORDER BY discount DESC
                LIMIT ?
                """;
        Object[] args = category != null ? new Object[]{category, limit} : new Object[]{limit};
        return jdbc.query(sql, (rs, i) -> new Deal(
                rs.getLong("id"), rs.getString("name"), rs.getString("retailer"), rs.getString("category"),
                rs.getString("currency"), rs.getBigDecimal("current_price"), rs.getBigDecimal("all_time_low"),
                rs.getBigDecimal("avg_price_30d"), rs.getBigDecimal("discount"), rs.getBoolean("at_low"),
                rs.getString("trend_label")), args);
    }

    public List<DailyPoint> daily(long productId, int days) {
        return jdbc.query("""
                SELECT day, min_price, max_price, avg_price, close_price FROM daily_price_summary
                WHERE product_id = ? AND day >= (UTC_DATE() - INTERVAL ? DAY)
                ORDER BY day
                """, (rs, i) -> new DailyPoint(rs.getDate("day").toLocalDate(), rs.getBigDecimal("min_price"),
                rs.getBigDecimal("max_price"), rs.getBigDecimal("avg_price"), rs.getBigDecimal("close_price")),
                productId, days);
    }

    public List<CategoryPoint> categoryTrend(String category, int days) {
        return jdbc.query("""
                SELECT day, avg_price, product_count FROM category_trends
                WHERE category = ? AND day >= (UTC_DATE() - INTERVAL ? DAY)
                ORDER BY day
                """, (rs, i) -> new CategoryPoint(rs.getDate("day").toLocalDate(),
                rs.getBigDecimal("avg_price"), rs.getInt("product_count")), category, days);
    }

    public List<String> categories() {
        return jdbc.queryForList(
                "SELECT DISTINCT category FROM products WHERE category IS NOT NULL ORDER BY category", String.class);
    }

    public Overview overview() {
        return jdbc.queryForObject("""
                SELECT (SELECT COUNT(*) FROM retailers) AS retailers,
                       (SELECT COUNT(*) FROM products) AS products,
                       (SELECT COUNT(*) FROM price_records) AS records,
                       (SELECT COUNT(*) FROM watches WHERE active = TRUE) AS watches,
                       (SELECT COUNT(*) FROM alerts WHERE status = 'SENT') AS sent,
                       (SELECT COUNT(*) FROM products WHERE in_stock = FALSE) AS oos,
                       (SELECT MAX(computed_at) FROM product_price_stats) AS computed
                """, (rs, i) -> new Overview(rs.getLong("retailers"), rs.getLong("products"),
                rs.getLong("records"), rs.getLong("watches"), rs.getLong("sent"), rs.getLong("oos"),
                instant(rs, "computed")));
    }

    private static Instant instant(ResultSet rs, String col) throws SQLException {
        Timestamp ts = rs.getTimestamp(col);
        return ts == null ? null : ts.toInstant();
    }
}
