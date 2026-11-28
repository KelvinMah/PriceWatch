package com.pricewatch.repository;

import com.pricewatch.domain.PriceRecord;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface PriceRecordRepository extends JpaRepository<PriceRecord, Long> {

    /** Range scan on idx_price_records_product_time (product_id, observed_at). */
    @Query("""
            select r from PriceRecord r
            where r.productId = :productId and r.observedAt between :from and :to
            order by r.observedAt desc
            """)
    List<PriceRecord> findHistory(@Param("productId") Long productId,
                                  @Param("from") Instant from,
                                  @Param("to") Instant to,
                                  Pageable pageable);
}
