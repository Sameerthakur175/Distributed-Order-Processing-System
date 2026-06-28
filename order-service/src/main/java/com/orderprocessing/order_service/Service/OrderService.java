package com.orderprocessing.order_service.Service;


import com.orderprocessing.order_service.DTO.CreateOrderRequest;
import com.orderprocessing.order_service.DTO.OrderResponse;
import com.orderprocessing.order_service.Entity.Order;
import com.orderprocessing.order_service.Entity.OrderStatus;
import com.orderprocessing.order_service.Exception.OrderNotFoundException;
import com.orderprocessing.order_service.kafka.OrderEventPublisher;
import com.orderprocessing.order_service.Repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventPublisher eventPublisher;
    private final RedisTemplate<String, Object> redisTemplate;

    private static final String ORDER_CACHE_PREFIX = "order:";

    public OrderResponse createOrder(CreateOrderRequest request) {

        Order order = Order.builder()
                .userId(request.getUserId())
                .productId(request.getProductId())
                .quantity(request.getQuantity())
                .status(OrderStatus.PENDING)
                .totalAmount(BigDecimal.valueOf(request.getQuantity() * 100L))
                .build();
        Order saved = orderRepository.save(order);
        log.info("Order saved in DB with id: {}", saved.getId());


        try {
            eventPublisher.publishOrderPlaced(saved);
        } catch (Exception ex) {
            log.error("Failed to publish order event for orderId: {}. Order is saved but event was not published.",
                    saved.getId(), ex);
        }


        try {
            redisTemplate.opsForValue().set(
                    ORDER_CACHE_PREFIX + saved.getId(),
                    saved,
                    Duration.ofMinutes(30)
            );
            log.info("Order cached in Redis with id: {}", saved.getId());
        } catch (Exception ex) {
            log.warn("Failed to cache order in Redis for orderId: {}. Continuing without cache.",
                    saved.getId(), ex);
        }

        return mapToResponse(saved);
    }

    public OrderResponse getOrder(String orderId) {

        try {
            Object cached = redisTemplate.opsForValue().get(ORDER_CACHE_PREFIX + orderId);
            if (cached != null) {
                log.info("Order cache hit in Redis for id: {}", orderId);
                return mapToResponse((Order) cached);
            }
        } catch (Exception ex) {
            log.warn("Redis read failed for orderId: {}. Falling back to DB.", orderId, ex);
        }

        log.info("Fetching order from DB for id: {}", orderId);
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return mapToResponse(order);
    }

    public List<OrderResponse> getOrderByUser(String userId) {
        return orderRepository.findByUserId(userId)
                .stream()
                .map(this::mapToResponse)
                .toList();
    }

    private OrderResponse mapToResponse(Order saved) {
        return OrderResponse.builder()
                .id(saved.getId())
                .productId(saved.getProductId())
                .userId(saved.getUserId())
                .quantity(saved.getQuantity())
                .orderStatus(saved.getStatus())
                .totalAmount(saved.getTotalAmount())
                .createdAt(saved.getCreatedAt())
                .build();
    }
}
