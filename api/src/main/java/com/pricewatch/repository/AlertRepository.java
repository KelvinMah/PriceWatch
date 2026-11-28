package com.pricewatch.repository;

import com.pricewatch.domain.Alert;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface AlertRepository extends JpaRepository<Alert, Long> {

    @Query("""
            select a from Alert a, Watch w
            where a.watchId = w.id and w.email = :email
            order by a.createdAt desc
            """)
    List<Alert> findRecentForEmail(@Param("email") String email, Pageable pageable);

    List<Alert> findByProductIdOrderByCreatedAtDesc(Long productId, Pageable pageable);
}
