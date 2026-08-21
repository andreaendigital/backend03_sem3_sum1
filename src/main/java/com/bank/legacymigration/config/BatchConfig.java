package com.bank.legacymigration.config;

import com.bank.legacymigration.model.AnnualStatement;
import com.bank.legacymigration.model.Interest;
import com.bank.legacymigration.model.Transaction;
import com.bank.legacymigration.processor.AnnualStatementProcessor;
import com.bank.legacymigration.processor.InterestProcessor;
import com.bank.legacymigration.processor.TransactionProcessor;
import com.bank.legacymigration.config.AnnualStatementSummaryTasklet;

import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;

import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.infrastructure.item.file.mapping.BeanWrapperFieldSetMapper;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

@Configuration
public class BatchConfig {

    @Bean
    public FlatFileItemReader<Transaction> transactionReader() {

        return new FlatFileItemReaderBuilder<Transaction>()
                .name("transactionReader")
                .resource(new ClassPathResource("transacciones.csv"))
                .linesToSkip(1)
                .delimited()
                .names("id", "fecha", "monto", "tipo")
                .fieldSetMapper(new BeanWrapperFieldSetMapper<>() {{
                    setTargetType(Transaction.class);
                    setCustomEditors(java.util.Map.of(
                            java.time.LocalDate.class,
                            new java.beans.PropertyEditorSupport() {
                                @Override
                                public void setAsText(String text) {
                                    setValue(java.time.LocalDate.parse(text));
                                }
                            }
                    ));
                }})
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<Transaction> transactionWriter(
            DataSource dataSource) {

        JdbcBatchItemWriter<Transaction> writer =
                new JdbcBatchItemWriter<>();

        writer.setDataSource(dataSource);

        writer.setSql("""
                INSERT INTO daily_transaction_summary
                (
                    fecha,
                    total_transacciones,
                    total_creditos,
                    total_debitos,
                    anomalias
                )
                VALUES (
                    :fecha,
                    1,
                    :credito,
                    :debito,
                    :anomalias
                )
                ON DUPLICATE KEY UPDATE
                    total_transacciones = total_transacciones + 1,
                    total_creditos = total_creditos + VALUES(total_creditos),
                    total_debitos = total_debitos + VALUES(total_debitos),
                    anomalias = anomalias + VALUES(anomalias)
                """);

        writer.setItemSqlParameterSourceProvider(transaction -> {

            double credito = 0;
            double debito = 0;
            int anomalias = 0;

            if ("credito".equalsIgnoreCase(transaction.getTipo())) {
                credito = transaction.getMonto().doubleValue();
            }

            if ("debito".equalsIgnoreCase(transaction.getTipo())) {
                debito = transaction.getMonto().doubleValue();
            }

            if (transaction.isAnomalia()) {
                anomalias = 1;
            }

            return new org.springframework.jdbc.core.namedparam.MapSqlParameterSource()
                    .addValue("fecha", transaction.getFecha())
                    .addValue("credito", credito)
                    .addValue("debito", debito)
                    .addValue("anomalias", anomalias);
        });

        writer.afterPropertiesSet();

        return writer;
    }

    @Bean
    public Step transactionStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            FlatFileItemReader<Transaction> transactionReader,
            TransactionProcessor transactionProcessor,
            JdbcBatchItemWriter<Transaction> transactionWriter,
            CustomSkipPolicy customSkipPolicy,
            org.springframework.core.retry.RetryPolicy customRetryPolicy,
            org.springframework.core.task.AsyncTaskExecutor batchTaskExecutor,
            PerformanceStepListener performanceStepListener,
            LoggingSkipListener loggingSkipListener) {

        return new StepBuilder("transactionStep", jobRepository)
                .<Transaction, Transaction>chunk(5)
                .reader(transactionReader)
                .processor(transactionProcessor)
                .writer(transactionWriter)
                .transactionManager(transactionManager)
                .faultTolerant()
                .skipPolicy(customSkipPolicy)
                .retryPolicy(customRetryPolicy)
                .taskExecutor(batchTaskExecutor)
                .listener((org.springframework.batch.core.listener.StepExecutionListener) performanceStepListener)
                .listener((org.springframework.batch.core.listener.SkipListener<Object, Object>) loggingSkipListener)
                .build();
    }

    @Bean
    public Job dailyTransactionJob(
            JobRepository jobRepository,
            Step transactionStep) {

        return new JobBuilder("dailyTransactionJob", jobRepository)
                .start(transactionStep)
                .build();
    }

    // ==========================================
    // JOB 2: CÁLCULO DE INTERESES MENSUALES
    // ==========================================

    @Bean
    public FlatFileItemReader<Interest> interestReader() {

        return new FlatFileItemReaderBuilder<Interest>()
                .name("interestReader")
                .resource(new ClassPathResource("intereses.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "nombre", "saldo", "edad", "tipo")
                .fieldSetMapper(new BeanWrapperFieldSetMapper<>() {{
                    setTargetType(Interest.class);
                }})
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<Interest> interestWriter(
            DataSource dataSource) {

        JdbcBatchItemWriter<Interest> writer =
                new JdbcBatchItemWriter<>();

        writer.setDataSource(dataSource);

        writer.setSql("""
                INSERT INTO interests
                (
                    cuenta_id,
                    nombre,
                    saldo,
                    edad,
                    tipo,
                    interes_calculado,
                    saldo_final
                )
                VALUES (
                    :cuentaId,
                    :nombre,
                    :saldo,
                    :edad,
                    :tipo,
                    :interesCalculado,
                    :saldoFinal
                )
                ON DUPLICATE KEY UPDATE
                    nombre = VALUES(nombre),
                    saldo = VALUES(saldo),
                    edad = VALUES(edad),
                    tipo = VALUES(tipo),
                    interes_calculado = VALUES(interes_calculado),
                    saldo_final = VALUES(saldo_final)
                """);

        writer.setItemSqlParameterSourceProvider(
                item -> new org.springframework.jdbc.core.namedparam.BeanPropertySqlParameterSource(item)
        );

        writer.afterPropertiesSet();

        return writer;
    }

    @Bean
    public Step interestStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            FlatFileItemReader<Interest> interestReader,
            InterestProcessor interestProcessor,
            JdbcBatchItemWriter<Interest> interestWriter,
            CustomSkipPolicy customSkipPolicy,
            org.springframework.core.retry.RetryPolicy customRetryPolicy,
            org.springframework.core.task.AsyncTaskExecutor batchTaskExecutor,
            PerformanceStepListener performanceStepListener,
            LoggingSkipListener loggingSkipListener) {

        return new StepBuilder("interestStep", jobRepository)
                .<Interest, Interest>chunk(5)
                .reader(interestReader)
                .processor(interestProcessor)
                .writer(interestWriter)
                .transactionManager(transactionManager)
                .faultTolerant()
                .skipPolicy(customSkipPolicy)
                .retryPolicy(customRetryPolicy)
                .taskExecutor(batchTaskExecutor)
                .listener((org.springframework.batch.core.listener.StepExecutionListener) performanceStepListener)
                .listener((org.springframework.batch.core.listener.SkipListener<Object, Object>) loggingSkipListener)
                .build();
    }

    @Bean
    public Job monthlyInterestJob(
            JobRepository jobRepository,
            Step interestStep) {

        return new JobBuilder("monthlyInterestJob", jobRepository)
                .start(interestStep)
                .build();
    }

    // ==========================================
    // JOB 3: ESTADOS DE CUENTA ANUALES (PARTE 1 - DETALLE)
    // ==========================================

    @Bean
    public FlatFileItemReader<AnnualStatement> annualStatementReader() {

        return new FlatFileItemReaderBuilder<AnnualStatement>()
                .name("annualStatementReader")
                .resource(new ClassPathResource("cuentas_anuales.csv"))
                .linesToSkip(1)
                .delimited()
                .names("cuentaId", "fechaTransaccion", "monto", "descripcion")
                .fieldSetMapper(new BeanWrapperFieldSetMapper<>() {{
                    setTargetType(AnnualStatement.class);
                    setCustomEditors(java.util.Map.of(
                            java.time.LocalDate.class,
                            new java.beans.PropertyEditorSupport() {
                                @Override
                                public void setAsText(String text) {
                                    setValue(java.time.LocalDate.parse(text));
                                }
                            }
                    ));
                }})
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<AnnualStatement> annualStatementWriter(
            DataSource dataSource) {

        JdbcBatchItemWriter<AnnualStatement> writer =
                new JdbcBatchItemWriter<>();

        writer.setDataSource(dataSource);

        writer.setSql("""
                INSERT INTO annual_statements
                (
                    cuenta_id,
                    fecha,
                    transaccion,
                    monto,
                    descripcion
                )
                VALUES (
                    :cuentaId,
                    :fechaTransaccion,
                    :transaccion,
                    :monto,
                    :descripcion
                )
                """);

        writer.setItemSqlParameterSourceProvider(
                item -> new org.springframework.jdbc.core.namedparam.BeanPropertySqlParameterSource(item)
        );

        writer.afterPropertiesSet();

        return writer;
    }

    @Bean
    public Step annualStatementDetailStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            FlatFileItemReader<AnnualStatement> annualStatementReader,
            AnnualStatementProcessor annualStatementProcessor,
            JdbcBatchItemWriter<AnnualStatement> annualStatementWriter,
            CustomSkipPolicy customSkipPolicy,
            org.springframework.core.retry.RetryPolicy customRetryPolicy,
            org.springframework.core.task.AsyncTaskExecutor batchTaskExecutor,
            PerformanceStepListener performanceStepListener,
            LoggingSkipListener loggingSkipListener) {

        return new StepBuilder("annualStatementDetailStep", jobRepository)
                .<AnnualStatement, AnnualStatement>chunk(5)
                .reader(annualStatementReader)
                .processor(annualStatementProcessor)
                .writer(annualStatementWriter)
                .transactionManager(transactionManager)
                .faultTolerant()
                .skipPolicy(customSkipPolicy)
                .retryPolicy(customRetryPolicy)
                .taskExecutor(batchTaskExecutor)
                .listener((org.springframework.batch.core.listener.StepExecutionListener) performanceStepListener)
                .listener((org.springframework.batch.core.listener.SkipListener<Object, Object>) loggingSkipListener)
                .build();
    }

    @Bean
    public Step annualStatementSummaryStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            AnnualStatementSummaryTasklet annualStatementSummaryTasklet) {

        return new StepBuilder("annualStatementSummaryStep", jobRepository)
                .tasklet(annualStatementSummaryTasklet, transactionManager)
                .build();
    }

    @Bean
    public Job annualStatementJob(
            JobRepository jobRepository,
            Step annualStatementDetailStep,
            Step annualStatementSummaryStep) {

        return new JobBuilder("annualStatementJob", jobRepository)
                .start(annualStatementDetailStep)
                .next(annualStatementSummaryStep)
                .build();
    }
}