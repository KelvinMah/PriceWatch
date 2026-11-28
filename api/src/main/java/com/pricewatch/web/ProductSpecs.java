package com.pricewatch.web;

import com.pricewatch.domain.Product;
import org.springframework.data.jpa.domain.Specification;

final class ProductSpecs {

    private ProductSpecs() {}

    static Specification<Product> nameContains(String q) {
        return (root, query, cb) -> q == null || q.isBlank() ? null
                : cb.like(cb.lower(root.get("name")), "%" + q.toLowerCase().trim() + "%");
    }

    static Specification<Product> inCategory(String category) {
        return (root, query, cb) -> category == null || category.isBlank() ? null
                : cb.equal(root.get("category"), category);
    }

    static Specification<Product> atRetailer(String retailerCode) {
        return (root, query, cb) -> retailerCode == null || retailerCode.isBlank() ? null
                : cb.equal(root.join("retailer").get("code"), retailerCode.toLowerCase());
    }

    static Specification<Product> inStockOnly(Boolean inStock) {
        return (root, query, cb) -> inStock == null ? null : cb.equal(root.get("inStock"), inStock);
    }
}
