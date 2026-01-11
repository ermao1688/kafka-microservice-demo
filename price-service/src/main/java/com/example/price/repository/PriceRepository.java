package com.example.price.repository;

import com.example.price.domain.PriceEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface PriceRepository extends JpaRepository<PriceEntity, Long> {
    
    @Query("SELECT p FROM PriceEntity p WHERE p.productId = ?1 AND p.effectiveTo IS NULL")
    Optional<PriceEntity> findCurrentPriceByProductId(Long productId);
    
    List<PriceEntity> findByProductIdOrderByCreatedAtDesc(Long productId);
    
    @Query("SELECT MAX(p.priceVersion) FROM PriceEntity p WHERE p.productId = ?1")
    Long findMaxVersionByProductId(Long productId);
}

