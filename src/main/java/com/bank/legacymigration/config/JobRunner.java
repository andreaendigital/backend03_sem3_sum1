package com.bank.legacymigration.config;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

@Component
public class JobRunner implements CommandLineRunner {

    private final JobLauncher jobLauncher;
    private final Job dailyTransactionJob;
    private final Job monthlyInterestJob;
    private final Job annualStatementJob;

    public JobRunner(JobLauncher jobLauncher,
                      Job dailyTransactionJob,
                      Job monthlyInterestJob,
                      Job annualStatementJob) {
        this.jobLauncher = jobLauncher;
        this.dailyTransactionJob = dailyTransactionJob;
        this.monthlyInterestJob = monthlyInterestJob;
        this.annualStatementJob = annualStatementJob;
    }

    @Override
    public void run(String... args) throws Exception {

        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();

        jobLauncher.run(dailyTransactionJob, params);
        jobLauncher.run(monthlyInterestJob, params);
        jobLauncher.run(annualStatementJob, params);
    }
}