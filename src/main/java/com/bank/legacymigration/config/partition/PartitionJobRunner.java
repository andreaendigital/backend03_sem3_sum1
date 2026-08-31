package com.bank.legacymigration.config.partition;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

/**
 * Runner OPCIONAL del Job particionado.
 *
 * Solo se activa cuando se ejecuta con la propiedad:
 *   --batch.partition.enabled=true
 * (o la variable de entorno BATCH_PARTITION_ENABLED=true).
 *
 * Asi el modelo de particiones puede ejecutarse y compararse de forma aislada,
 * sin interferir con los 3 Jobs multihilo que lanza JobRunner.
 */
@Component
@ConditionalOnProperty(name = "batch.partition.enabled", havingValue = "true")
public class PartitionJobRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(PartitionJobRunner.class);

    private final JobOperator jobOperator;
    private final Job partitionedInterestJob;
    private final ApplicationContext context;

    public PartitionJobRunner(JobOperator jobOperator,
                              Job partitionedInterestJob,
                              ApplicationContext context) {
        this.jobOperator = jobOperator;
        this.partitionedInterestJob = partitionedInterestJob;
        this.context = context;
    }

    @Override
    public void run(String... args) throws Exception {
        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();

        log.info("[PARTITION] Lanzando partitionedInterestJob (modelo de particiones)...");
        jobOperator.start(partitionedInterestJob, params);

        // Cierre limpio para benchmarking.
        System.exit(SpringApplication.exit(context));
    }
}
