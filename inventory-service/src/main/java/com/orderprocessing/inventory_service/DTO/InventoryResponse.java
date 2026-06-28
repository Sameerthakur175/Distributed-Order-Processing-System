package com.orderprocessing.inventory_service.DTO;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class InventoryResponse {

    private String id;
    private String productId;
    private Integer availableQuantity;
}
