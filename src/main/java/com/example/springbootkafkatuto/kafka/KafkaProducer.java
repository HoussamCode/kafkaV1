package com.example.springbootkafkatuto.kafka;

import org.slf4j.Logger;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducer {
    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(KafkaProducer.class);
    private static final String nameTOPIC = "my-topic";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }


    public void sendMessage(String message){
        logger.info(String.format("Message sent -> %s", message));
        kafkaTemplate.send(nameTOPIC, message);
    }


}
