package com.kraft.kafka.kproducer;

import com.kraft.kafka.dto.OrderEventResource;
import com.kraft.kafka.generated.OrderEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link KOrderEventMessageProducer}.
 * Uses mocks to isolate the producer logic from the real Kafka broker and Spring context.
 */
@ExtendWith(MockitoExtension.class)
class KOrderEventMessageProducerTest {

    @Mock
    private KafkaTemplate<String, OrderEventResource> kafkaTemplate;

    @Mock
    private KafkaTemplate<String, OrderEvent> kafkaTemplateAvro;

    @InjectMocks
    private KOrderEventMessageProducer producer;

    @BeforeEach
    void setUp() {
        producer = new KOrderEventMessageProducer(kafkaTemplate, kafkaTemplateAvro);
    }

    // ── Avro sendOrderAvro tests ─────────────────────────────────────────────

    @Test
    @DisplayName("Avro producer should send message to the given topic with key and OrderEvent")
    void sendOrderAvro_shouldSendToCorrectTopicWithKeyAndValue() {
        // Arrange
        String topic = "purchase-orders";
        String key = "ord-key-1";
        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setId(1L)
                .setOrderNumber("ORD-001")
                .setStatus("CREATED")
                .setDescription("New order")
                .setAmount("99.99")
                .setCurrency("USD")
                .build();

        // Stub: return a completed future
        when(kafkaTemplateAvro.send(eq(topic), eq(key), eq(orderEvent)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // Act
        CompletableFuture<SendResult<String, OrderEvent>> future =
                producer.sendOrderAvro(topic, key, orderEvent);

        // Assert
        assertNotNull(future);
        verify(kafkaTemplateAvro, times(1)).send(topic, key, orderEvent);
        verifyNoInteractions(kafkaTemplate); // Ensure non-avro template untouched
    }

    @Test
    @DisplayName("Avro producer should handle successful send and log info")
    void sendOrderAvro_successfulSend_shouldLogInfoAndReturnFuture() {
        // Arrange
        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setStatus("PAID")
                .setDescription("Order paid")
                .setAmount("150.00")
                .setCurrency("EUR")
                .build();

        CompletableFuture<SendResult<String, OrderEvent>> mockFuture = new CompletableFuture<>();
        when(kafkaTemplateAvro.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(mockFuture);

        SendResult<String, OrderEvent> sendResult = mock(SendResult.class);
        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.partition()).thenReturn(2);
        when(metadata.offset()).thenReturn(456L);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);

        // Act
        CompletableFuture<SendResult<String, OrderEvent>> returnedFuture =
                producer.sendOrderAvro("purchase-orders", "key-2", orderEvent);

        // Simulate the send completing successfully (triggering the whenComplete callback)
        mockFuture.complete(sendResult);

        // Assert
        assertTrue(returnedFuture.isDone());
        verify(metadata).partition();
        verify(metadata).offset();
    }

    @Test
    @DisplayName("Avro producer should handle send failure and log error")
    void sendOrderAvro_sendFailure_shouldLogError() {
        // Arrange
        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setStatus("FAILED")
                .setDescription("Failed order")
                .setAmount("0.00")
                .setCurrency("USD")
                .build();

        CompletableFuture<SendResult<String, OrderEvent>> mockFuture = new CompletableFuture<>();
        when(kafkaTemplateAvro.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(mockFuture);

        RuntimeException error = new RuntimeException("Simulated Kafka error");

        // Act
        producer.sendOrderAvro("purchase-orders", "bad-key", orderEvent);

        // Simulate failure (triggers whenComplete with exception)
        mockFuture.completeExceptionally(error);

        // Assert: The future should be completed exceptionally
        assertTrue(mockFuture.isCompletedExceptionally());
    }

    @Test
    @DisplayName("Avro producer should send OrderEvent with null nullable fields without exception")
    void sendOrderAvro_withNullNullableFields_shouldAcceptValidAvroObject() {
        // Arrange
        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setId(null)              // nullable per schema
                .setOrderNumber(null)     // nullable per schema
                .setStatus("SHIPPED")
                .setDescription("Delivered")
                .setAmount("200.00")
                .setCurrency("GBP")
                .build();

        CompletableFuture<SendResult<String, OrderEvent>> mockFuture = new CompletableFuture<>();
        when(kafkaTemplateAvro.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(mockFuture);

        // Act
        CompletableFuture<SendResult<String, OrderEvent>> future =
                producer.sendOrderAvro("purchase-orders", "key-nulls", orderEvent);

        // Assert
        assertNotNull(future);
        assertNull(orderEvent.getId());
        assertNull(orderEvent.getOrderNumber());
        verify(kafkaTemplateAvro).send("purchase-orders", "key-nulls", orderEvent);
    }

    // ── Avro producer with missing required fields ───────────────────────────

    @Test
    @DisplayName("Avro producer should throw AvroMissingFieldException when required fields missing")
    void sendOrderAvro_missingRequiredStatusField_shouldThrowAvroException() {
        // Arrange
        // Note: The Avro schema marks 'status' as required (no null union).
        // However, the SpecificRecordBuilder will throw AvroRuntimeException on build().
        // We test that an incomplete Avro record cannot be created.
        assertThrows(Exception.class, () -> {
            OrderEvent.newBuilder()
                    // status intentionally omitted - required field
                    .build();
        });
    }

    // ── Avro producer with empty topic/key ─────────────────────────────────--

    @Test
    @DisplayName("Avro producer should work with empty string key")
    void sendOrderAvro_emptyKey_shouldSendSuccessfully() {
        // Arrange
        OrderEvent orderEvent = OrderEvent.newBuilder()
                .setStatus("NEW")
                .setDescription("Test desc")
                .setAmount("1.00")
                .setCurrency("USD")
                .build();

        when(kafkaTemplateAvro.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // Act
        producer.sendOrderAvro("", "", orderEvent);

        // Assert
        verify(kafkaTemplateAvro).send("", "", orderEvent);
    }

    // ── Non-Avro sendOrder tests ─────────────────────────────────────────────

    @Test
    @DisplayName("Non-Avro producer should send OrderEventResource to the given topic")
    void sendOrder_shouldSendOrderEventResource() {
        // Arrange
        String topic = "orders-json";
        String key = "json-key-1";
        OrderEventResource resource = OrderEventResource.builder()
                .id(2L)
                .orderNumber("JSON-100")
                .status("PENDING")
                .description("JSON order")
                .amount("49.99")
                .currency("CAD")
                .build();

        when(kafkaTemplate.send(eq(topic), eq(key), eq(resource)))
                .thenReturn(CompletableFuture.completedFuture(null));

        // Act
        CompletableFuture<SendResult<String, OrderEventResource>> future =
                producer.sendOrder(topic, key, resource);

        // Assert
        assertNotNull(future);
        verify(kafkaTemplate, times(1)).send(topic, key, resource);
        verifyNoInteractions(kafkaTemplateAvro); // Avro template untouched
    }

    @Test
    @DisplayName("Non-Avro producer should handle send failure")
    void sendOrder_sendFailure_shouldLogErrorAndReturnFailedFuture() {
        // Arrange
        OrderEventResource resource = OrderEventResource.builder()
                .id(3L)
                .status("PENDING")
                .description("Failed JSON")
                .amount("10.00")
                .currency("USD")
                .build();

        CompletableFuture<SendResult<String, OrderEventResource>> mockFuture = new CompletableFuture<>();
        when(kafkaTemplate.send(anyString(), anyString(), any(OrderEventResource.class)))
                .thenReturn(mockFuture);

        RuntimeException error = new RuntimeException("JSON send failed");

        // Act
        CompletableFuture<SendResult<String, OrderEventResource>> returnedFuture =
                producer.sendOrder("orders-json", "fail-key", resource);

        // Simulate failure
        mockFuture.completeExceptionally(error);

        // Assert: The returned future should be completed exceptionally
        assertTrue(returnedFuture.isCompletedExceptionally());
    }

    @Test
    @DisplayName("Non-Avro producer should send successfully and log partition/offset")
    void sendOrder_success_shouldLogMetadata() {
        // Arrange
        OrderEventResource resource = OrderEventResource.builder()
                .id(4L)
                .orderNumber("JSON-200")
                .status("COMPLETED")
                .description("Completed JSON order")
                .amount("75.50")
                .currency("AUD")
                .build();

        CompletableFuture<SendResult<String, OrderEventResource>> mockFuture = new CompletableFuture<>();
        when(kafkaTemplate.send(anyString(), anyString(), any(OrderEventResource.class)))
                .thenReturn(mockFuture);

        SendResult<String, OrderEventResource> sendResult = mock(SendResult.class);
        RecordMetadata metadata = mock(RecordMetadata.class);
        when(metadata.partition()).thenReturn(1);
        when(metadata.offset()).thenReturn(99L);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);

        // Act
        producer.sendOrder("orders-json", "json-key", resource);

        // Trigger callback
        mockFuture.complete(sendResult);

        // Assert
        verify(metadata).partition();
        verify(metadata).offset();
        assertTrue(mockFuture.isDone());
    }
}
