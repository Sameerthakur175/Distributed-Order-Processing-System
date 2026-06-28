package com.orderprocessing.inventory_service.Exception;




public class InventoryNotFoundException extends RuntimeException {

    private final String productId;

    public InventoryNotFoundException(String productId) {
        super("Product not found in inventory: " + productId);
        this.productId = productId;
    }

    public String getProductId() {
        return productId;
    }
}
