package com.kraft.kafka.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class HistoryEvent {

    private UUID eventId;
    private String eventType;
    private String orderId;
    private String userId;
    private String status;
    private String description;
    private Object payload;

}
