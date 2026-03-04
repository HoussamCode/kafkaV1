package com.example.springbootkafkatuto.kafka;

import com.example.springbootkafkatuto.model.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

@Service
public class UserEventProducer {
    private static final Logger logger = LoggerFactory.getLogger(UserEventProducer.class);
    private static final String USER_EVENTS_TOPIC = "user-events";

    private final KafkaTemplate<String, User> kafkaTemplate;

    public UserEventProducer(KafkaTemplate<String, User> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishUserCreatedEvent(User user) {
        logger.info("Événement: Utilisateur créé -> {}", user);
        sendEvent(user, "USER_CREATED");
    }
    public void publishUserUpdatedEvent(User user) {
        logger.info("Événement: Utilisateur mis à jour -> {}", user);
        sendEvent(user, "USER_UPDATED");
    }
    public void publishUserDeletedEvent(Long userId) {
        logger.info("Événement: Utilisateur supprimé (ID: {})", userId);
        User dummyUser = new User();
        dummyUser.setId(userId);
        sendEvent(dummyUser, "USER_DELETED");
    }
    //pour envoyer l'événement au topic Kafka

    private void sendEvent(User user, String eventType) {
        Message<User> message = MessageBuilder
                .withPayload(user)
                .setHeader(KafkaHeaders.TOPIC, USER_EVENTS_TOPIC)
                .setHeader("eventType", eventType)
                .build();
        kafkaTemplate.send(message);
    }


}

