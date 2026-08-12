package com.kraft.kafka.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class OrderEventResource {

    private Long id;
    private String orderNumber;
    private String status;
    private String description;
    private String amount;
    private String currency;

}
