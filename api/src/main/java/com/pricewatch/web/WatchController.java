package com.pricewatch.web;

import com.pricewatch.domain.Watch;
import com.pricewatch.repository.AlertRepository;
import com.pricewatch.repository.ProductRepository;
import com.pricewatch.repository.WatchRepository;
import com.pricewatch.web.ApiDtos.AlertDto;
import com.pricewatch.web.ApiDtos.WatchDto;
import com.pricewatch.web.ApiDtos.WatchRequest;
import jakarta.validation.Valid;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api")
public class WatchController {

    private final WatchRepository watches;
    private final ProductRepository products;
    private final AlertRepository alerts;

    public WatchController(WatchRepository watches, ProductRepository products, AlertRepository alerts) {
        this.watches = watches;
        this.products = products;
        this.alerts = alerts;
    }

    /** Create a watch, or update/reactivate the existing one for this (product, email). */
    @PostMapping("/watches")
    @Transactional
    public ResponseEntity<WatchDto> upsert(@Valid @RequestBody WatchRequest req) {
        if (!products.existsById(req.productId())) {
            throw new NotFoundException("Product " + req.productId() + " not found");
        }
        String email = req.email().trim().toLowerCase();
        boolean restock = req.notifyRestock() == null || req.notifyRestock();
        return watches.findByProductIdAndEmail(req.productId(), email)
                .map(w -> {
                    w.update(req.targetPrice(), restock);
                    return ResponseEntity.ok(WatchDto.from(w));
                })
                .orElseGet(() -> ResponseEntity.status(HttpStatus.CREATED).body(WatchDto.from(
                        watches.save(new Watch(req.productId(), email, req.targetPrice(), restock)))));
    }

    @GetMapping("/watches")
    @Transactional(readOnly = true)
    public List<WatchDto> list(@RequestParam String email) {
        return watches.findByEmailAndActiveTrueOrderByCreatedAtDesc(email.trim().toLowerCase())
                .stream().map(WatchDto::from).toList();
    }

    @DeleteMapping("/watches/{id}")
    @Transactional
    public ResponseEntity<Void> delete(@PathVariable long id) {
        Watch w = watches.findById(id).orElseThrow(() -> new NotFoundException("Watch " + id + " not found"));
        w.deactivate();
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/alerts")
    @Transactional(readOnly = true)
    public List<AlertDto> alerts(@RequestParam(required = false) String email,
                                 @RequestParam(required = false) Long productId,
                                 @RequestParam(defaultValue = "50") int limit) {
        PageRequest page = PageRequest.of(0, Math.min(Math.max(limit, 1), 200));
        if (email != null) {
            return alerts.findRecentForEmail(email.trim().toLowerCase(), page).stream().map(AlertDto::from).toList();
        }
        if (productId != null) {
            return alerts.findByProductIdOrderByCreatedAtDesc(productId, page).stream().map(AlertDto::from).toList();
        }
        throw new IllegalArgumentException("Provide either 'email' or 'productId'");
    }
}
