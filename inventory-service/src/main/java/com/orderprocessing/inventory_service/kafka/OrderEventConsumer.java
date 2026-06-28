package com.orderprocessing.inventory_service.kafka;


import com.orderprocessing.inventory_service.Exception.InsufficientStockException;
import com.orderprocessing.inventory_service.Exception.InventoryNotFoundException;
import com.orderprocessing.inventory_service.Service.InventoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final InventoryService inventoryService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.order-confirmed}")
    private String orderConfirmedTopic;

    @Value("${kafka.topics.order-failed}")
    private String orderFailedTopic;

    @KafkaListener(
            topics = "${kafka.topics.order-placed}",
            groupId = "inventory-service"
    )
    public void handleOrderPlaced(OrderEvent event) {
        log.info("Received order event for orderId: {} productId: {} quantity: {}",
                event.getOrderId(), event.getProductId(), event.getQuantity());

        try {
            inventoryService.reserveStock(event.getProductId(), event.getQuantity());


            event.setStatus("CONFIRMED");
            kafkaTemplate.send(orderConfirmedTopic, event.getOrderId(), event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish order-confirmed for orderId: {}",
                                    event.getOrderId(), ex);
                        } else {
                            log.info("Order confirmed for orderId: {} published to partition: {}",
                                    event.getOrderId(), result.getRecordMetadata().partition());
                        }
                    });

        } catch (InventoryNotFoundException | InsufficientStockException ex) {

            log.warn("Order failed for orderId: {} — {}", event.getOrderId(), ex.getMessage());
            event.setStatus("FAILED");
            kafkaTemplate.send(orderFailedTopic, event.getOrderId(), event)
                    .whenComplete((result, sendEx) -> {
                        if (sendEx != null) {
                            log.error("Failed to publish order-failed for orderId: {}",
                                    event.getOrderId(), sendEx);
                        } else {
                            log.info("Order failed event published for orderId: {} to partition: {}",
                                    event.getOrderId(), result.getRecordMetadata().partition());
                        }
                    });

        } catch (Exception ex) {

            log.error("Unexpected error processing order event for orderId: {}",
                    event.getOrderId(), ex);
            throw ex;
        }
    }
}
