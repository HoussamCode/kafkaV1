package com.example.springbootkafkatuto.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);

    @RetryableTopic(
            attempts = "3",
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(topics = "my-topic", groupId = "myGroup")
    public void consume(String message) {
        logger.info("Received -> {}", message);

        // simulater une erreur
        throw new RuntimeException("Simulated exception");
    }

    @DltHandler
    public void dltHandler(String message) {
        logger.error(String.format("Message moved to DLT -> %s", message));
    }
}