package com.orderprocessing.order_service.kafka;


import com.orderprocessing.order_service.Entity.Order;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.order-placed}")
    private String orderPlacedTopic;

    public void publishOrderPlaced(Order order) {
        OrderEvent event = OrderEvent.builder()
                .orderId(order.getId())
                .productId(order.getProductId())
                .userId(order.getUserId())
                .quantity(order.getQuantity())
                .status(order.getStatus().name())
                .build();
        kafkaTemplate.send(orderPlacedTopic, order.getId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish order event for orderId: {} to topic: {}",
                                order.getId(), orderPlacedTopic, ex);
                    } else {
                        log.info("Successfully published order event for orderId: {} to topic: {} partition: {}",
                                order.getId(), orderPlacedTopic,
                                result.getRecordMetadata().partition());
                    }
                });
    }
}
