package com.pricewatch.web;

import com.pricewatch.analytics.AnalyticsDtos.CategoryPoint;
import com.pricewatch.analytics.AnalyticsDtos.Deal;
import com.pricewatch.analytics.AnalyticsDtos.Overview;
import com.pricewatch.analytics.AnalyticsRepository;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/analytics")
public class AnalyticsController {

    private final AnalyticsRepository analytics;

    public AnalyticsController(AnalyticsRepository analytics) {
        this.analytics = analytics;
    }

    @GetMapping("/overview")
    public Overview overview() {
        return analytics.overview();
    }

    @GetMapping("/deals")
    public List<Deal> deals(@RequestParam(required = false) String category,
                            @RequestParam(defaultValue = "20") int limit) {
        return analytics.deals(category, Math.min(Math.max(limit, 1), 100));
    }

    @GetMapping("/categories")
    public List<String> categories() {
        return analytics.categories();
    }

    @GetMapping("/categories/{category}/trend")
    public List<CategoryPoint> categoryTrend(@PathVariable String category,
                                             @RequestParam(defaultValue = "90") int days) {
        return analytics.categoryTrend(category, Math.min(Math.max(days, 1), 730));
    }
}
