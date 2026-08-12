package com.kraft.kafka.service;

import com.kraft.kafka.config.KafkaTopics;
import com.kraft.kafka.dto.OrderEventResource;
import com.kraft.kafka.generated.OrderEvent;
import com.kraft.kafka.kproducer.KOrderEventMessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderService {

    private final KOrderEventMessageProducer kraftMessageProducer;
    private final KafkaTopics kafkaTopics;

    public CompletableFuture<SendResult<String, OrderEventResource>> sendOrder(OrderEventResource orderEvent) {

        orderEvent.setOrderNumber(UUID.randomUUID().toString());
        return kraftMessageProducer.sendOrder(
                kafkaTopics.getOrder(),
                orderEvent.getOrderNumber(),
                orderEvent);
    }

    public CompletableFuture<SendResult<String, OrderEvent>> sendOrderAvro(OrderEventResource resource) {

        resource.setOrderNumber(UUID.randomUUID().toString());

        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setId(resource.getId())
                .setOrderNumber(resource.getOrderNumber())
                .setAmount(resource.getAmount())
                .setCurrency(resource.getCurrency())
                .setStatus(resource.getStatus())
                .setDescription(resource.getDescription())
                .build();


        return kraftMessageProducer.sendOrderAvro(
                kafkaTopics.getOrder(),
                orderEvent.getOrderNumber(),
                orderEvent);
    }


}
