package com.pricewatch.repository;

import com.pricewatch.domain.Product;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface ProductRepository extends JpaRepository<Product, Long>, JpaSpecificationExecutor<Product> {

    /** Served by the composite unique index uq_products_retailer_sku (retailer_id, external_sku). */
    @EntityGraph(attributePaths = "retailer")
    @Query("select p from Product p where p.retailer.code = :retailerCode and p.externalSku = :sku")
    Optional<Product> findByRetailerCodeAndSku(@Param("retailerCode") String retailerCode, @Param("sku") String sku);

    @EntityGraph(attributePaths = "retailer")
    Optional<Product> findWithRetailerById(Long id);

    /** Search results always render the retailer, so fetch it in the same query (no N+1). */
    @Override
    @EntityGraph(attributePaths = "retailer")
    Page<Product> findAll(Specification<Product> spec, Pageable pageable);

    long countByInStockFalse();
}
