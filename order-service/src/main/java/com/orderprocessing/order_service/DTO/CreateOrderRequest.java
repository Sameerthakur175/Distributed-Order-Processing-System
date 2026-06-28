package com.orderprocessing.order_service.DTO;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Data;
import lombok.NonNull;

@Data
public class CreateOrderRequest {

    @NotBlank(message = "Product ID is Required")
    private String productId;

    @NotNull(message = "Quantity is Required")
    @Min(value = 1,message = "Minimum Quantity must be 1")
    private Integer quantity;

    @NotBlank(message = "UserId is Required")
    private String userId;
}
