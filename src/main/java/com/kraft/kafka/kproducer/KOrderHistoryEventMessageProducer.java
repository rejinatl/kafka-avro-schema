package com.kraft.kafka.kproducer;

import com.kraft.kafka.dto.HistoryEvent;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@AllArgsConstructor
@Slf4j
public class KOrderHistoryEventMessageProducer {

    private final KafkaTemplate<String, HistoryEvent> kafkaTemplate;

    public CompletableFuture<SendResult<String, HistoryEvent>> sendOrderHistory(
            String topic,
            String key,
            HistoryEvent event) {

        return kafkaTemplate.send(topic, key, event)
                .whenComplete((result, ex) -> {

                    if (ex != null) {
                        log.error("Failed to send HistoryEvent to topic={}, key={} ", topic, key, ex);
                    }
                    else {

                        log.info("HistoryEvent sent successfully to topic={}, partition={}, offset={}", topic,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }

                });
    }
}
