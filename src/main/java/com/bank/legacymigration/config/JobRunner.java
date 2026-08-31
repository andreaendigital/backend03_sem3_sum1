package com.bank.legacymigration.config;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "batch.partition.enabled", havingValue = "false", matchIfMissing = true)
public class JobRunner implements CommandLineRunner {

    // En Spring Batch 6 JobLauncher quedo deprecado (removal en 6.2+).
    // JobOperator extiende JobLauncher y ademas soporta stop/restart/abandon,
    // por lo que es el reemplazo recomendado. El metodo start(Job, JobParameters)
    // sustituye directamente al antiguo JobLauncher.run(Job, JobParameters).
    private final JobOperator jobOperator;
    private final Job dailyTransactionJob;
    private final Job monthlyInterestJob;
    private final Job annualStatementJob;
    private final ApplicationContext context;

    public JobRunner(JobOperator jobOperator,
                      Job dailyTransactionJob,
                      Job monthlyInterestJob,
                      Job annualStatementJob,
                      ApplicationContext context) {
        this.jobOperator = jobOperator;
        this.dailyTransactionJob = dailyTransactionJob;
        this.monthlyInterestJob = monthlyInterestJob;
        this.annualStatementJob = annualStatementJob;
        this.context = context;
    }

    @Override
    public void run(String... args) throws Exception {

        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();

        jobOperator.start(dailyTransactionJob, params);
        jobOperator.start(monthlyInterestJob, params);
        jobOperator.start(annualStatementJob, params);

        // Cierre limpio para benchmarking: apaga el contexto y termina la JVM
        // con el exit code de Spring, en vez de dejar el proceso vivo.
        System.exit(SpringApplication.exit(context));
    }
}
