package com.example.springbootkafkatuto.batch;

import com.example.springbootkafkatuto.model.User;
import com.example.springbootkafkatuto.repository.UserRepository;
import org.springframework.batch.core.*;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import com.example.springbootkafkatuto.kafka.UserEventProducer;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.ItemWriter;
import org.springframework.batch.item.data.RepositoryItemReader;
import org.springframework.batch.item.data.builder.RepositoryItemReaderBuilder;
  import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.domain.Sort;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Duration;
import java.util.Collections;


@Configuration
@EnableBatchProcessing
public class UserBatchConfig {

    private final UserRepository userRepository;
    private final UserEventProducer userEventProducer;

    public UserBatchConfig(UserRepository userRepository, UserEventProducer userEventProducer) {
        this.userRepository = userRepository;
        this.userEventProducer = userEventProducer;
    }


    //pour lire les utilisateurs depuis MySQL
    @Bean
    public RepositoryItemReader<User> userReader() {
        return new RepositoryItemReaderBuilder<User>()
                .name("userReader")
                .repository(userRepository)
                .methodName("findAll")
                .pageSize(50)
                .sorts(Collections.singletonMap("id", Sort.Direction.ASC))
                .build();
    }

    @Bean
    public ItemProcessor<User, User> userProcessor() {
        return user -> {
            if (user.getName() == null) {
                System.out.println(" User INVALIDE (name=null) - ID: " + user.getId());
            }
            return user;
        };
    }

    @Bean
    public ItemWriter<User> kafkaUserWriter() {
        return users -> {
            for (User user : users) {
                try {
                    userEventProducer.publishUserCreatedEvent(user);
                    System.out.println("Message envoyé pour User ID: " + user.getId());
                } catch (Exception e) {
                    System.err.println("Erreur envoi Kafka pour User ID: " + user.getId());
                }
            }
        };
    }

    @Bean
    public Step sendUsersToKafkaStep(JobRepository jobRepository,
                                     PlatformTransactionManager transactionManager) {
        return new StepBuilder("sendUsersToKafkaStep", jobRepository)
                .<User, User>chunk(10, transactionManager) // Traite par lots de 10 utilisateurs
                .reader(userReader())
                .processor(userProcessor())
                .writer(kafkaUserWriter())
                .build();
    }

    @Bean
    public Job testDltJob(JobRepository jobRepository, Step sendUsersToKafkaStep) {
        return new JobBuilder("testDltJob", jobRepository)
                .start(sendUsersToKafkaStep)
                .listener(new JobExecutionListener() {
                    @Override
                    public void beforeJob(JobExecution jobExecution) {
                        System.out.println("\n ========================================");
                        System.out.println(" DÉBUT DU BATCH - Test DLT Handler");
                        System.out.println(" ========================================\n");
                    }

                    @Override
                    public void afterJob(JobExecution jobExecution) {
                        System.out.println("\n ========================================");
                        System.out.println(" FIN DU BATCH");
                        System.out.println(" Statut: " + jobExecution.getStatus());

                        // Calcul de la durée
                        if (jobExecution.getEndTime() != null && jobExecution.getStartTime() != null) {
                            Duration duration = Duration.between(
                                    jobExecution.getStartTime(),
                                    jobExecution.getEndTime()
                            );
                            System.out.println(" Durée: " + duration.toMillis() + " ms");
                        }

                        StepExecution stepExecution = jobExecution.getStepExecutions().iterator().next();
                        System.out.println(" Users lus: " + stepExecution.getReadCount());
                        System.out.println(" Users écrits: " + stepExecution.getWriteCount());
                        System.out.println(" ========================================\n");
                    }
                })
                .build();
    }
}