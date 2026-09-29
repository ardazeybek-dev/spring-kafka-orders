package com.ardazeybek.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    public static final String ORDERS_TOPIC = "orders";
    public static final String STOCK_RESULTS_TOPIC = "stock-results";

    // Spring's KafkaAdmin creates these on startup if they don't exist yet.
    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name(ORDERS_TOPIC).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic stockResultsTopic() {
        return TopicBuilder.name(STOCK_RESULTS_TOPIC).partitions(3).replicas(1).build();
    }
}
