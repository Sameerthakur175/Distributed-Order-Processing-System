package com.orderprocessing.order_service.DTO;


import com.orderprocessing.order_service.Entity.OrderStatus;
import lombok.Builder;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
public class OrderResponse {

    private String id;
    private String userId;
    private String productId;
    private Integer quantity;
    private BigDecimal totalAmount;
    private OrderStatus orderStatus;
    private LocalDateTime createdAt;

}
