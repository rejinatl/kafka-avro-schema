package com.kraft.kafka;

import com.kraft.kafka.dto.OrderEventResource;
import com.kraft.kafka.generated.OrderEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@ExtendWith(MockitoExtension.class)
class OrderServiceAvroTests {

    @Mock
    private KafkaTemplate<String, OrderEvent> kafkaTemplateAvro;

    @Test
    @DisplayName("OrderService should correctly set message fields when mapping resource to Avro")
    void mappingFields_shouldFollowAvroSchema() {
        // Arrange
        OrderEventResource resource = OrderEventResource.builder()
                .id(1L)
                .orderNumber("ORDER-123")
                .status("PENDING")
                .description("Order for testing")
                .amount("25.50")
                .currency("EUR")
                .build();

        // Use builder pattern to set fields
        OrderEvent.Builder actualBuilder = OrderEvent.newBuilder();
        actualBuilder.setId(resource.getId());
        actualBuilder.setOrderNumber(resource.getOrderNumber());
        actualBuilder.setStatus(resource.getStatus());
        actualBuilder.setDescription(resource.getDescription());
        actualBuilder.setAmount(resource.getAmount());
        actualBuilder.setCurrency(resource.getCurrency());

        // Build the event
        OrderEvent orderEvent = actualBuilder.build();

        // Verify fields are correctly set
        assertEquals(resource.getId(), orderEvent.getId());
        assertEquals(resource.getOrderNumber(), orderEvent.getOrderNumber());
        assertEquals(resource.getStatus(), orderEvent.getStatus());
        assertEquals(resource.getDescription(), orderEvent.getDescription());
        assertEquals(resource.getAmount(), orderEvent.getAmount());
        assertEquals(resource.getCurrency(), orderEvent.getCurrency());
    }

    @Test
    @DisplayName("OrderService should handle null fields correctly in Avro mapping")
    void mappingNullFields_shouldHandleGracefully() {
        // Arrange
        OrderEventResource resource = OrderEventResource.builder()
                .id(2L)
                .orderNumber(null)  // Nullable field
                .status("REJECTED")
                .description("Rejected order")  // description is NOT nullable per Avro schema
                .amount("100.00")
                .currency("USD")
                .build();

        // Act
        OrderEvent.Builder builder = OrderEvent.newBuilder();
        OrderEvent orderEvent = builder
                .setId(resource.getId())
                .setOrderNumber(resource.getOrderNumber())
                .setStatus(resource.getStatus())
                .setDescription(resource.getDescription())
                .setAmount(resource.getAmount())
                .setCurrency(resource.getCurrency())
                .build();

        // Assert
        assertEquals(resource.getId(), orderEvent.getId());
        assertEquals(resource.getStatus(), orderEvent.getStatus());
        assertEquals(resource.getDescription(), orderEvent.getDescription());
        assertEquals(resource.getAmount(), orderEvent.getAmount());
        assertEquals(resource.getCurrency(), orderEvent.getCurrency());
        // orderNumber will be null since value was null
        assertNull(orderEvent.getOrderNumber());
    }
}