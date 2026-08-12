package com.kraft.kafka.controller;

import com.kraft.kafka.dto.HistoryEvent;
import com.kraft.kafka.dto.OrderEventResource;
import com.kraft.kafka.service.OrderHistoryService;
import com.kraft.kafka.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.apache.avro.reflect.ReflectData;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private  final OrderService orderService;

    private final OrderHistoryService orderHistoryService;

    @PostMapping
    public CompletableFuture<ResponseEntity<Map<String, Object>>> sendOrder(@RequestBody OrderEventResource orderEvent) {

        return orderService.sendOrder(
                        orderEvent)
                .thenApply(result -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("topic", result.getRecordMetadata().topic());
                    response.put("partition", result.getRecordMetadata().partition());
                    response.put("offset", result.getRecordMetadata().offset());
                    response.put("timestamp", result.getRecordMetadata().timestamp());

                    return ResponseEntity.ok(response);
                })
                .exceptionally(ex -> {
                    Map<String, Object> error = new HashMap<>();
                    error.put("error", ex.getMessage());
                    return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                            .body(error);
                });
    }

    @PostMapping("/avro")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> sendOrderAvro(@RequestBody OrderEventResource orderEvent) {

        return orderService.sendOrderAvro(
                        orderEvent)
                .thenApply(result -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("topic", result.getRecordMetadata().topic());
                    response.put("partition", result.getRecordMetadata().partition());
                    response.put("offset", result.getRecordMetadata().offset());
                    response.put("timestamp", result.getRecordMetadata().timestamp());

                    return ResponseEntity.ok(response);
                })
                .exceptionally(ex -> {
                    Map<String, Object> error = new HashMap<>();
                    error.put("error", ex.getMessage());
                    return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                            .body(error);
                });
    }

    @PostMapping("/history")
    public CompletableFuture<ResponseEntity<Map<String, Object>>> createHistoryEvent(@RequestBody HistoryEvent historyEvent) {

        return orderHistoryService.createHistoryEvent(
                        historyEvent)
                .thenApply(result -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("topic", result.getRecordMetadata().topic());
                    response.put("partition", result.getRecordMetadata().partition());
                    response.put("offset", result.getRecordMetadata().offset());
                    response.put("timestamp", result.getRecordMetadata().timestamp());

                    return ResponseEntity.ok(response);
                })
                .exceptionally(ex -> {
                    Map<String, Object> error = new HashMap<>();
                    error.put("error", ex.getMessage());
                    return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                            .body(error);
                });
    }

    @GetMapping("/avsc")
    public ResponseEntity<String> getAvsc() {

        return ResponseEntity.ok(ReflectData.get().getSchema(OrderEventResource.class).toString());
    }

}
