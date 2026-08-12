package com.kraft.kafka.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "kafka.topics")
@Setter
@Getter
public class KafkaTopics {

    private String order;
    private String orderDlt;
    private String orderHistory;
    private String orderHistoryDlt;
    private String orderHistoryArchive;
    private String orderHistoryArchiveDlt;
}
