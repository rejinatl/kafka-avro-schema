package com.kraft.kafka.kproducer;

import com.kraft.kafka.dto.OrderEventResource;
import com.kraft.kafka.generated.OrderEvent;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@AllArgsConstructor
@Slf4j
public class KOrderEventMessageProducer {

    private final KafkaTemplate<String, OrderEventResource> kafkaTemplate;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplateAvro;

    public CompletableFuture<SendResult<String, OrderEventResource>> sendOrder(
            String topic,
            String key,
            OrderEventResource order) {

        return kafkaTemplate.send(topic, key, order)
                .whenComplete((result, ex) -> {

                    if (ex != null) {
                        log.error("Failed to send order to topic={}, key={} ", topic, key, ex);
                    }
                    else {

                        log.info("Order sent successfully to topic={}, partition={}, offset={}", topic,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }

                });

    }

    public CompletableFuture<SendResult<String, OrderEvent>> sendOrderAvro(
            String topic,
            String key,
            OrderEvent order) {

        return kafkaTemplateAvro.send(topic, key, order)
                .whenComplete((result, ex) -> {

                    if (ex != null) {
                        log.error("Failed to send order to topic={}, key={} ", topic, key, ex);
                    }
                    else {

                        log.info("Avro schema validated order sent successfully to topic={}, partition={}, offset={}", topic,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });
    }
}
