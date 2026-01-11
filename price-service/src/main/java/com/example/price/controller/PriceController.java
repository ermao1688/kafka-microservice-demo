package com.example.price.controller;

import com.example.price.service.PriceManageService;
import com.stream.base.domain.Price;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/prices")
public class PriceController {

    @Autowired
    private PriceManageService priceManageService;

    @GetMapping
    public ResponseEntity<List<Price>> getAllPrices() {
        return ResponseEntity.ok(priceManageService.getAllPrices());
    }

    @GetMapping("/{productId}")
    public ResponseEntity<Price> getCurrentPrice(@PathVariable Long productId) {
        return ResponseEntity.ok(priceManageService.getCurrentPrice(productId));
    }

    @GetMapping("/{productId}/history")
    public ResponseEntity<List<Price>> getPriceHistory(@PathVariable Long productId) {
        return ResponseEntity.ok(priceManageService.getPriceHistory(productId));
    }

    // Update original price
    @PostMapping("/{productId}/original")
    public ResponseEntity<Price> updateOriginalPrice(
            @PathVariable Long productId,
            @RequestParam BigDecimal price) {
        return ResponseEntity.ok(priceManageService.updateOriginalPrice(productId, price));
    }

    // Apply discount (percentage)
    @PostMapping("/{productId}/discount")
    public ResponseEntity<Price> applyDiscount(
            @PathVariable Long productId,
            @RequestParam BigDecimal discountPercentage) {
        return ResponseEntity.ok(priceManageService.applyDiscount(productId, discountPercentage));
    }

    // Apply markdown (explicit price)
    @PostMapping("/{productId}/markdown")
    public ResponseEntity<Price> applyMarkdown(
            @PathVariable Long productId,
            @RequestParam BigDecimal markdownPrice) {
        return ResponseEntity.ok(priceManageService.applyMarkdown(productId, markdownPrice));
    }

    // Revert to original price
    @PostMapping("/{productId}/revert")
    public ResponseEntity<Price> revertToOriginal(@PathVariable Long productId) {
        return ResponseEntity.ok(priceManageService.revertToOriginal(productId));
    }
}

