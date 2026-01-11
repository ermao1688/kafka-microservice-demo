package com.example.order.service;

import com.stream.base.domain.Order;
import org.springframework.stereotype.Service;

@Service
public class OrderManageService {

    public Order confirm(Order orderPayment, Order orderStock) {
        Order order = new Order(orderPayment.getId(),
                orderPayment.getCustomerId(),
                orderPayment.getProductId(),
                orderPayment.getProductCount(),
                orderPayment.getPrice());
        
        // Preserve price snapshot from payment order (immutable)
        if (orderPayment.getPriceSnapshot() != null) {
            order.setPriceSnapshot(orderPayment.getPriceSnapshot());
            order.setTotalAmount(orderPayment.getTotalAmount());
        }
        
        if (orderPayment.getStatus().equals("ACCEPT") && orderStock.getStatus().equals("ACCEPT")) {
            order.setStatus("CONFIRMED");
        } else if (orderPayment.getStatus().equals("REJECT") && orderStock.getStatus().equals("REJECT")) {
            order.setStatus("REJECTED");
        } else if (orderPayment.getStatus().equals("REJECT") || orderStock.getStatus().equals("REJECT")) {
            String source = orderPayment.getStatus().equals("REJECT") ? "payment" : "stock";
            order.setStatus("ROLLBACK");
            order.setSource(source);
        }
        return order;
    }
}
