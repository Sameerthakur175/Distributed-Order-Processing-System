package com.orderprocessing.notification_service.kafka;


import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class NotificationConsumer {

    @KafkaListener(
            topics = "${spring.kafka.topics.order-confirmed}",
            groupId = "notification-service"
    )
    public void handleOrderConfirmed(OrderEvent event) {
        try {
            log.info("NOTIFICATION: Order CONFIRMED for userId: {} | orderId: {} | productId: {} | quantity: {}",
                    event.getUserId(),
                    event.getOrderId(),
                    event.getProductId(),
                    event.getQuantity()
            );
            // In production: send email/SMS to user
        } catch (Exception ex) {
            log.error("Failed to process order-confirmed notification for orderId: {} userId: {}",
                    event.getOrderId(), event.getUserId(), ex);
            throw ex;
        }
    }

    @KafkaListener(
            topics = "${spring.kafka.topics.order-failed}",
            groupId = "notification-service"
    )
    public void handleOrderFailed(OrderEvent event) {
        try {
            log.warn("NOTIFICATION: Order FAILED for userId: {} | orderId: {} | productId: {} | quantity: {}",
                    event.getUserId(),
                    event.getOrderId(),
                    event.getProductId(),
                    event.getQuantity()
            );
            // In production: notify user that order failed due to insufficient stock
        } catch (Exception ex) {
            log.error("Failed to process order-failed notification for orderId: {} userId: {}",
                    event.getOrderId(), event.getUserId(), ex);
            throw ex;
        }
    }
}
