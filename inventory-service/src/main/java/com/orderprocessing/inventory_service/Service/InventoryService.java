package com.orderprocessing.inventory_service.Service;


import com.orderprocessing.inventory_service.Entity.Inventory;
import com.orderprocessing.inventory_service.Exception.InsufficientStockException;
import com.orderprocessing.inventory_service.Exception.InventoryNotFoundException;
import com.orderprocessing.inventory_service.Repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {
    private final InventoryRepository inventoryRepository;

    @Transactional
    public boolean reserveStock(String productId, Integer quantity) {
        Inventory inventory = inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> {
                    log.warn("Product not found in inventory: {}", productId);
                    return new InventoryNotFoundException(productId);
                });

        if (inventory.getAvailableQuantity() < quantity) {
            log.warn("Insufficient stock for productId: {} requested: {} available: {}",
                    productId, quantity, inventory.getAvailableQuantity());
            throw new InsufficientStockException(productId, quantity, inventory.getAvailableQuantity());
        }

        inventory.setAvailableQuantity(inventory.getAvailableQuantity() - quantity);
        inventoryRepository.save(inventory);
        log.info("Stock reserved for productId: {} quantity: {} remaining: {}",
                productId, quantity, inventory.getAvailableQuantity());
        return true;
    }
}
