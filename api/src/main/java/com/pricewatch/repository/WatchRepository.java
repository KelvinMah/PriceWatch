package com.pricewatch.repository;

import com.pricewatch.domain.Watch;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface WatchRepository extends JpaRepository<Watch, Long> {

    /** Served by idx_watches_product_active (product_id, active). Locked to serialize cooldown updates. */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select w from Watch w where w.productId = :productId and w.active = true")
    List<Watch> findActiveForUpdate(@Param("productId") Long productId);

    List<Watch> findByEmailAndActiveTrueOrderByCreatedAtDesc(String email);

    Optional<Watch> findByProductIdAndEmail(Long productId, String email);

    long countByActiveTrue();
}
