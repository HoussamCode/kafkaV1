package com.example.springbootkafkatuto.config;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic createTopic() {
        return TopicBuilder.name("my-topic")
                .build();
    }

    @Bean
    public NewTopic createJsonTopic() {
        return TopicBuilder.name("json-topic")
                .build();
    }

    @Bean
    public NewTopic createUserTopic() {
        return TopicBuilder.name("user-events")
                .partitions(1)
                .replicas(1)
                .build();
    }


















    @Bean
    public NewTopic createUserCommandTopic() {
        return TopicBuilder.name("user-commands")
                .partitions(1)
                .replicas(1)
                .build();
    }
}

