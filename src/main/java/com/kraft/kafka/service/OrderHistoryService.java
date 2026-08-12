package com.kraft.kafka.service;

import com.kraft.kafka.config.KafkaTopics;
import com.kraft.kafka.dto.HistoryEvent;
import com.kraft.kafka.kproducer.KOrderHistoryEventMessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderHistoryService {

    private final KOrderHistoryEventMessageProducer kraftMessageProducer;
    private final KafkaTopics kafkaTopics;

    public CompletableFuture<SendResult<String, HistoryEvent>> createHistoryEvent(HistoryEvent historyEvent) {

        historyEvent.setEventId(UUID.randomUUID());

        return kraftMessageProducer.sendOrderHistory(
                kafkaTopics.getOrderHistory(),
                historyEvent.getEventId().toString(),
                historyEvent);

    }
}
