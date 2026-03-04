package com.example.springbootkafkatuto.controller;
import com.example.springbootkafkatuto.repository.UserRepository;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.JobParametersInvalidException;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.repository.JobExecutionAlreadyRunningException;
import org.springframework.batch.core.repository.JobInstanceAlreadyCompleteException;
import org.springframework.batch.core.repository.JobRestartException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/batch")
public class BatchController {

    private final JobLauncher jobLauncher;
    private final UserRepository userRepository;
    private final Job testDltJob;

    public BatchController(JobLauncher jobLauncher, UserRepository userRepository, Job testDltJob) {
        this.jobLauncher = jobLauncher;
        this.userRepository = userRepository;
        this.testDltJob = testDltJob;
    }

    @PostMapping("/test-dlt")
    public String launchDltTest() {
        try {
            JobParameters jobParameters = new JobParametersBuilder()
                    .addLong("startTime", System.currentTimeMillis())
                    .toJobParameters();

            jobLauncher.run(testDltJob, jobParameters);

            return " Batch DLT Test lancé avec succès ! \n\n" +
                    " Vérifie maintenant :\n" +
                    "1. Les logs de l'application pour voir le traitement\n" +
                    "2. Les messages dans le topic Kafka 'user-events'\n" +
                    "3. Les messages dans le DLT topic 'user-events-dlt'\n" +
                    "4. Le DltHandler qui traite les messages échoués";

        } catch (JobExecutionAlreadyRunningException e) {
            return " Le batch est en cours d'exécution ";
        } catch (JobRestartException e) {
            return " Erreur de redémarrage du batch : " + e.getMessage();
        } catch (JobInstanceAlreadyCompleteException e) {
            return " Ce batch a déjà été complété. Relancez avec de nouveaux paramètres.";
        } catch (JobParametersInvalidException e) {
            return " Paramètres du batch invalides : " + e.getMessage();
        } catch (Exception e) {
            return " Erreur lors du lancement du batch : " + e.getMessage();
        }
    }
    @GetMapping("/test-connection")
    public String testDatabaseConnection() {
        try {
            long count = userRepository.count();

            // Compte les users avec name null
            long invalidUsers = userRepository.findAll()
                    .stream()
                    .filter(user -> user.getName() == null)
                    .count();

            return " Connexion MySQL OK !\n\n" +
                    " Total users dans la DB : " + count + "\n" +
                    " Users avec name=null : " + invalidUsers + "\n" +
                    " Users valides : " + (count - invalidUsers) + "\n\n" +
                    " Le batch va lire ces " + count + " users depuis MySQL !";

        } catch (Exception e) {
            return " Erreur de connexion MySQL : " + e.getMessage();
        }
    }
}