package com.example.delivery.controller;

import com.example.delivery.service.DeliveryManageService;
import com.stream.base.domain.Delivery;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/deliveries")
public class DeliveryController {

    @Autowired
    private DeliveryManageService deliveryManageService;

    @GetMapping
    public ResponseEntity<List<Delivery>> getAllDeliveries() {
        return ResponseEntity.ok(deliveryManageService.getAllDeliveries());
    }

    @GetMapping("/{id}")
    public ResponseEntity<Delivery> getDelivery(@PathVariable Long id) {
        return deliveryManageService.getDeliveryById(id)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/order/{orderId}")
    public ResponseEntity<Delivery> getDeliveryByOrderId(@PathVariable Long orderId) {
        return deliveryManageService.getDeliveryByOrderId(orderId)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/{id}/dispatch")
    public ResponseEntity<Delivery> dispatchDelivery(@PathVariable Long id) {
        return ResponseEntity.ok(deliveryManageService.updateStatus(id, "DISPATCHED"));
    }

    @PostMapping("/{id}/complete")
    public ResponseEntity<Delivery> completeDelivery(@PathVariable Long id) {
        return ResponseEntity.ok(deliveryManageService.updateStatus(id, "DELIVERED"));
    }
}

