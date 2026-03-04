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
public class UserEventConsumer {
    private static final Logger logger = LoggerFactory.getLogger(UserEventConsumer.class);

    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "user-events",
            groupId = "user-event-listener-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleUserEvent(@Payload User user, @Header(name = "eventType", required = false) String eventType) {
        try {
            String event = (eventType != null) ? eventType : "UNKNOWN";

            switch (event) {
                case "USER_CREATED":
                    handleUserCreated(user);
                    break;
                case "USER_UPDATED":
                    handleUserUpdated(user);
                    break;
                case "USER_DELETED":
                    handleUserDeleted(user);
                    break;
                default:
                    logger.warn("Type d'événement inconnu: {}", event);
            }

        } catch (Exception e) {
            logger.error("Erreur lors du traitement de l'événement utilisateur : {}", e.getMessage(), e);
            throw new RuntimeException("Erreur lors du traitement de l'événement : " + e.getMessage(), e);
        }
    }


    private void handleUserCreated(User user) {
        if(user.getName()== null || user.getName().isEmpty()) {
            throw new RuntimeException("Email de l'utilisateur est manquant");
        }

        logger.info(" ÉVÉNEMENT: Nouvel utilisateur créé - ID: {}, Email: {}, Nom: {} {}",
                user.getId(), user.getEmail(), user.getName(), user.getLastName());
    }


    private void handleUserUpdated(User user) {
        logger.info(" ÉVÉNEMENT: Utilisateur mis à jour - ID: {}, Email: {}, Nom: {} {}",
                user.getId(), user.getEmail(), user.getName(), user.getLastName());
    }

    private void handleUserDeleted(User user) {
        logger.info(" ÉVÉNEMENT: Utilisateur supprimé - ID: {}", user.getId());

    }


    @DltHandler
    public void dltHandler(@Payload User user, @Header(name = "eventType", required = false) String eventType) {
        logger.error(" DLT: Message d'événement utilisateur non traitable. User ID: {}, Type: {}", user.getId(), eventType);
    }
}

