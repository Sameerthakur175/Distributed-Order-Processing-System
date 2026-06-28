package com.orderprocessing.order_service.kafka;


import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class OrderEvent {

    private String orderId;
    private String productId;
    private String userId;
    private Integer quantity;
    private String status;
}
