package com.orderprocessing.order_service.Controller;


import com.orderprocessing.order_service.DTO.CreateOrderRequest;
import com.orderprocessing.order_service.DTO.OrderResponse;
import com.orderprocessing.order_service.Entity.Order;
import com.orderprocessing.order_service.Repository.OrderRepository;
import com.orderprocessing.order_service.Service.OrderService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<OrderResponse> createOrder(
          @Valid @RequestBody CreateOrderRequest request) {
        log.info("Received Order Request For Product id: {}",request.getProductId());
        OrderResponse response = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }


    @GetMapping("/{orderId}")
    public ResponseEntity<OrderResponse> getOrder(
            @PathVariable String orderId) {
        log.info("Getting Order with id: {}",orderId);
        return ResponseEntity.ok(orderService.getOrder(orderId));
    }

    @GetMapping("/user/{userId}")
    public ResponseEntity<List<OrderResponse>> getOrdersByUser(
            @PathVariable String userId) {
        log.info("Fetching Orders by userId: {}",userId);
        return ResponseEntity.ok(orderService.getOrderByUser(userId));
    }


}
