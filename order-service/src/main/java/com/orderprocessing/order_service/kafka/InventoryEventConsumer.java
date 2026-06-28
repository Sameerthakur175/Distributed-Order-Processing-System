package com.orderprocessing.order_service.kafka;


import com.orderprocessing.order_service.Entity.Order;
import com.orderprocessing.order_service.Entity.OrderStatus;
import com.orderprocessing.order_service.Repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryEventConsumer {
    private final OrderRepository orderRepository;
    private final RedisTemplate<String, Object> redisTemplate;

    private static final String ORDER_CACHE_PREFIX = "order:";

    @KafkaListener(
            topics = "${kafka.topics.order-confirmed}",
            groupId = "order-service"
    )
    public void handleOrderConfirmed(OrderEvent event) {
        try {
            log.info("Inventory confirmed for orderId: {}", event.getOrderId());
            updateOrderStatus(event.getOrderId(), OrderStatus.CONFIRMED);
        } catch (Exception ex) {
            log.error("Failed to process order-confirmed event for orderId: {}", event.getOrderId(), ex);
            throw ex;
        }
    }

    @KafkaListener(
            topics = "${kafka.topics.order-failed}",
            groupId = "order-service"
    )
    public void handleOrderFailed(OrderEvent event) {
        try {
            log.error("Inventory failed for orderId: {}", event.getOrderId());
            updateOrderStatus(event.getOrderId(), OrderStatus.FAILED);
        } catch (Exception ex) {
            log.error("Failed to process order-failed event for orderId: {}", event.getOrderId(), ex);
            throw ex;
        }
    }

    private void updateOrderStatus(String orderId, OrderStatus status) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> {
                    log.error("Cannot update status — order not found in DB: {}", orderId);
                    return new IllegalStateException("Order not found for status update: " + orderId);
                });

        order.setStatus(status);
        Order updated = orderRepository.save(order);
        log.info("Order {} status updated to {}", orderId, status);


        try {
            redisTemplate.opsForValue().set(
                    ORDER_CACHE_PREFIX + orderId,
                    updated,
                    Duration.ofMinutes(30)
            );
            log.info("Redis cache updated for orderId: {}", orderId);
        } catch (Exception ex) {
            log.warn("Failed to update Redis cache for orderId: {}. DB is updated, cache is stale.",
                    orderId, ex);
        }
    }
}
