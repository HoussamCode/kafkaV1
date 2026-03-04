package com.example.springbootkafkatuto.kafka;

import com.example.springbootkafkatuto.model.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

@Service
public class JsonKafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(JsonKafkaConsumer.class);
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            exclude = { IllegalArgumentException.class },
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(topics = "json-topic", groupId = "myGroup")
    private void consume(@Payload User user, @Header(name = "eventType", required = false) String eventType){

        if(user.getId() == 0) {
            throw new IllegalArgumentException("User id is null");
        }
        if(user.getName()== null || user.getName().length() < 2) {
                throw new IllegalArgumentException("User name is too short");
        }

        String event = (eventType != null) ? eventType : "UNKNOWN";
        logger.info("Événement [{}] reçu pour l'utilisateur: {}", event, user.toString());

    }

    @DltHandler
    public void dltHandler(@Payload User user, @Header(name = "eventType", required = false) String eventType) {
        logger.error("Message non traitable envoyé au DLT. Utilisateur: {}. Type d'événement: {}", user, eventType);
    }
}

