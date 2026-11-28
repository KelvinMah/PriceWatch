package com.pricewatch.web;

import com.pricewatch.analytics.AnalyticsDtos.DailyPoint;
import com.pricewatch.analytics.AnalyticsDtos.ProductStats;
import com.pricewatch.analytics.AnalyticsRepository;
import com.pricewatch.domain.Product;
import com.pricewatch.repository.PriceRecordRepository;
import com.pricewatch.repository.ProductRepository;
import com.pricewatch.repository.RetailerRepository;
import com.pricewatch.web.ApiDtos.PageResponse;
import com.pricewatch.web.ApiDtos.PricePointDto;
import com.pricewatch.web.ApiDtos.ProductDto;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
@Transactional(readOnly = true)
public class ProductController {

    private static final int MAX_PAGE_SIZE = 100;
    private static final int MAX_HISTORY = 5_000;

    private final ProductRepository products;
    private final PriceRecordRepository records;
    private final RetailerRepository retailers;
    private final AnalyticsRepository analytics;

    public ProductController(ProductRepository products, PriceRecordRepository records,
                             RetailerRepository retailers, AnalyticsRepository analytics) {
        this.products = products;
        this.records = records;
        this.retailers = retailers;
        this.analytics = analytics;
    }

    @GetMapping("/products")
    public PageResponse<ProductDto> search(@RequestParam(required = false) String q,
                                           @RequestParam(required = false) String category,
                                           @RequestParam(required = false) String retailer,
                                           @RequestParam(required = false) Boolean inStock,
                                           @RequestParam(defaultValue = "0") int page,
                                           @RequestParam(defaultValue = "20") int size) {
        int pageSize = Math.min(Math.max(size, 1), MAX_PAGE_SIZE);
        Specification<Product> spec = Specification.where(ProductSpecs.nameContains(q))
                .and(ProductSpecs.inCategory(category))
                .and(ProductSpecs.atRetailer(retailer))
                .and(ProductSpecs.inStockOnly(inStock));
        Page<Product> result = products.findAll(spec,
                PageRequest.of(Math.max(page, 0), pageSize, Sort.by("name")));
        return new PageResponse<>(result.map(ProductDto::from).getContent(), result.getNumber(),
                result.getSize(), result.getTotalElements());
    }

    @GetMapping("/products/{id}")
    public ProductDto get(@PathVariable long id) {
        return products.findWithRetailerById(id).map(ProductDto::from)
                .orElseThrow(() -> new NotFoundException("Product " + id + " not found"));
    }

    /** Point lookup by natural key; uses the (retailer_id, external_sku) composite index. */
    @GetMapping("/products/lookup")
    public ProductDto lookup(@RequestParam String retailer, @RequestParam String sku) {
        return products.findByRetailerCodeAndSku(retailer.toLowerCase(), sku).map(ProductDto::from)
                .orElseThrow(() -> new NotFoundException("No product " + sku + " at " + retailer));
    }

    @GetMapping("/products/{id}/history")
    public List<PricePointDto> history(
            @PathVariable long id,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @RequestParam(defaultValue = "1000") int limit) {
        requireProduct(id);
        Instant end = to != null ? to : Instant.now();
        Instant start = from != null ? from : end.minus(90, ChronoUnit.DAYS);
        if (start.isAfter(end)) {
            throw new IllegalArgumentException("'from' must be before 'to'");
        }
        return records.findHistory(id, start, end, PageRequest.of(0, Math.min(Math.max(limit, 1), MAX_HISTORY)))
                .stream().map(PricePointDto::from).toList();
    }

    @GetMapping("/products/{id}/stats")
    public ProductStats stats(@PathVariable long id) {
        requireProduct(id);
        return analytics.statsFor(id)
                .orElseThrow(() -> new NotFoundException("No analytics yet for product " + id + "; run the Spark job"));
    }

    @GetMapping("/products/{id}/daily")
    public List<DailyPoint> daily(@PathVariable long id, @RequestParam(defaultValue = "90") int days) {
        requireProduct(id);
        return analytics.daily(id, Math.min(Math.max(days, 1), 730));
    }

    @GetMapping("/retailers")
    public List<Map<String, Object>> retailers() {
        return retailers.findAll(Sort.by("code")).stream()
                .map(r -> Map.<String, Object>of("id", r.getId(), "code", r.getCode(), "name", r.getName()))
                .toList();
    }

    private void requireProduct(long id) {
        if (!products.existsById(id)) {
            throw new NotFoundException("Product " + id + " not found");
        }
    }
}
