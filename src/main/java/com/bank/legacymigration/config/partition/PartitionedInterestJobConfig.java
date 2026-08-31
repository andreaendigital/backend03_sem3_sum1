package com.bank.legacymigration.config.partition;

import com.bank.legacymigration.config.CustomSkipPolicy;
import com.bank.legacymigration.config.LoggingSkipListener;
import com.bank.legacymigration.config.PerformanceStepListener;
import com.bank.legacymigration.model.Interest;
import com.bank.legacymigration.processor.InterestProcessor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.PartitionHandler;
import org.springframework.batch.core.partition.support.TaskExecutorPartitionHandler;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.database.JdbcPagingItemReader;
import org.springframework.batch.infrastructure.item.database.builder.JdbcPagingItemReaderBuilder;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.database.support.MySqlPagingQueryProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.BeanPropertySqlParameterSource;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

/**
 * Configuracion del escalado por PARTICIONES para el calculo de intereses.
 *
 * Modelo manager/worker:
 *   - partitionInterestManagerStep (manager): usa un {@link RangePartitioner}
 *     para dividir el rango de cuenta_id en N particiones y delega su ejecucion
 *     paralela al {@link TaskExecutorPartitionHandler}.
 *   - minionStep (worker): procesa una unica particion. Su reader es @StepScope
 *     y lee 'start'/'end' del stepExecutionContext de la particion activa.
 *
 * Se ejecuta como un Job independiente (partitionedInterestJob) para poder
 * COMPARARLO con el monthlyInterestJob multihilo original.
 *
 * Prerequisito: la tabla 'interests' debe contener los datos de origen. El Job
 * incluye un step tasklet previo (loadInterestsStep) que carga el CSV a la BD,
 * ya que el particionamiento por rango de clave requiere una fuente consultable
 * por rango (base de datos), a diferencia del FlatFileItemReader.
 */
@Configuration
public class PartitionedInterestJobConfig {

    private static final Logger log = LoggerFactory.getLogger(PartitionedInterestJobConfig.class);

    // ==========================================================
    // WORKER: reader @StepScope que lee el rango de la particion
    // ==========================================================

    /**
     * Reader del worker. Es @StepScope: se crea una instancia por particion,
     * inyectando 'start' y 'end' del ExecutionContext de esa particion.
     */
    @Bean
    @StepScope
    public JdbcPagingItemReader<Interest> partitionInterestReader(
            DataSource dataSource,
            @Value("#{stepExecutionContext['start']}") Long start,
            @Value("#{stepExecutionContext['end']}") Long end,
            @Value("#{stepExecutionContext['partitionName']}") String partitionName) throws Exception {

        log.info("[PARTITION] Reader de '{}' leyendo cuenta_id en [{}, {}]", partitionName, start, end);

        // Opcion B: se particiona por 'id' (PK subrogada unica), no por cuenta_id
        // (que esta duplicado). Asi cada particion cubre un sub-rango disjunto de
        // filas reales del CSV.
        MySqlPagingQueryProvider queryProvider = new MySqlPagingQueryProvider();
        queryProvider.setSelectClause("id, cuenta_id, nombre, saldo, edad, tipo");
        queryProvider.setFromClause("FROM interests");
        queryProvider.setWhereClause("WHERE id BETWEEN :start AND :end");
        queryProvider.setSortKeys(Map.of("id", org.springframework.batch.infrastructure.item.database.Order.ASCENDING));

        Map<String, Object> params = new HashMap<>();
        params.put("start", start);
        params.put("end", end);

        return new JdbcPagingItemReaderBuilder<Interest>()
                .name("partitionInterestReader")
                .dataSource(dataSource)
                .queryProvider(queryProvider)
                .parameterValues(params)
                .pageSize(5)
                .rowMapper((rs, rowNum) -> {
                    Interest i = new Interest();
                    i.setId(rs.getLong("id"));
                    i.setCuentaId(rs.getLong("cuenta_id"));
                    i.setNombre(rs.getString("nombre"));
                    i.setSaldo(rs.getBigDecimal("saldo"));
                    // getInt devuelve 0 para NULL; se preserva null para que el
                    // processor lo detecte como anomalia (edad nula).
                    int edad = rs.getInt("edad");
                    i.setEdad(rs.wasNull() ? null : edad);
                    i.setTipo(rs.getString("tipo"));
                    return i;
                })
                .build();
    }

    /**
     * Writer del worker: actualiza el interes calculado y el saldo final de
     * cada cuenta ya existente en la tabla interests.
     */
    @Bean
    public JdbcBatchItemWriter<Interest> partitionInterestWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<Interest>()
                .dataSource(dataSource)
                .sql("""
                        UPDATE interests
                        SET interes_calculado = :interesCalculado,
                            saldo_final = :saldoFinal
                        WHERE id = :id
                        """)
                .itemSqlParameterSourceProvider(BeanPropertySqlParameterSource::new)
                .build();
    }

    /**
     * Worker step (minionStep). Procesa una unica particion en chunks de 5.
     * Reutiliza el InterestProcessor con las reglas de negocio existentes.
     *
     * TOLERANCIA A FALLOS AISLADA POR PARTICION:
     *
     * Cada particion se ejecuta como una StepExecution independiente. Al
     * activar .faultTolerant() con las MISMAS politicas del modelo multihilo
     * (CustomSkipPolicy y customRetryPolicy), la tolerancia a fallos opera de
     * forma aislada dentro de cada worker:
     *
     *  - skipPolicy: el contador de skips (skipCount) es propio de cada
     *    StepExecution, por lo que el limite de 10 skips de CustomSkipPolicy se
     *    aplica POR PARTICION. Que una particion sature sus skips y falle NO
     *    consume el cupo de las demas ni las detiene.
     *
     *  - retryPolicy: los reintentos por errores transitorios de BD tambien son
     *    por chunk/particion; el backoff de una particion no bloquea a las otras
     *    (cada una corre en su propio hilo del partitionTaskExecutor).
     *
     *  - transactionManager: cada chunk confirma o revierte su propia
     *    transaccion. Un rollback en una particion solo afecta a ESE chunk;
     *    las anomalias auditadas van aparte via DataErrorWriter (REQUIRES_NEW),
     *    por lo que sobreviven al rollback.
     *
     *  - loggingSkipListener: registra cada skip indicando la etapa y el motivo,
     *    dando trazabilidad por particion.
     */
    @Bean
    public Step minionStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            JdbcPagingItemReader<Interest> partitionInterestReader,
            InterestProcessor interestProcessor,
            JdbcBatchItemWriter<Interest> partitionInterestWriter,
            CustomSkipPolicy customSkipPolicy,
            org.springframework.core.retry.RetryPolicy customRetryPolicy,
            PerformanceStepListener performanceStepListener,
            LoggingSkipListener loggingSkipListener) {

        return new StepBuilder("minionStep", jobRepository)
                .<Interest, Interest>chunk(5)
                .reader(partitionInterestReader)
                .processor(interestProcessor)
                .writer(partitionInterestWriter)
                .transactionManager(transactionManager)
                .faultTolerant()
                .skipPolicy(customSkipPolicy)
                .retryPolicy(customRetryPolicy)
                .listener((org.springframework.batch.core.listener.StepExecutionListener) performanceStepListener)
                .listener((org.springframework.batch.core.listener.SkipListener<Object, Object>) loggingSkipListener)
                .build();
    }

    // ==========================================================
    // MANAGER: partitioner + partition handler + manager step
    // ==========================================================

    /**
     * Particionador. Calcula el rango real [min, max] de cuenta_id en la tabla
     * y lo divide en gridSize particiones. Al ser @StepScope, la consulta del
     * rango ocurre al momento de ejecutar el Job (cuando los datos ya fueron
     * cargados por loadInterestsStep).
     */
    @Bean
    @StepScope
    public RangePartitioner rangePartitioner(DataSource dataSource) {
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        Long min = jdbc.queryForObject("SELECT MIN(id) FROM interests", Long.class);
        Long max = jdbc.queryForObject("SELECT MAX(id) FROM interests", Long.class);
        long minId = min != null ? min : 0L;
        long maxId = max != null ? max : -1L;
        log.info("[PARTITION] Rango detectado en tabla interests: id [{}, {}]", minId, maxId);
        return new RangePartitioner(minId, maxId);
    }

    /**
     * TaskExecutorPartitionHandler: orquesta la ejecucion paralela de los
     * workers. El gridSize y el executor se parametrizan por configuracion.
     */
    @Bean
    public PartitionHandler partitionHandler(
            Step minionStep,
            AsyncTaskExecutor partitionTaskExecutor,
            @Value("${batch.partition.grid-size:4}") int gridSize) {

        TaskExecutorPartitionHandler handler = new TaskExecutorPartitionHandler();
        handler.setStep(minionStep);
        handler.setTaskExecutor(partitionTaskExecutor);
        handler.setGridSize(gridSize);

        log.info("[PARTITION] TaskExecutorPartitionHandler configurado con gridSize={}", gridSize);
        return handler;
    }

    /**
     * Manager step: aplica el partitioner al worker 'minionStep' y delega la
     * ejecucion paralela al partitionHandler.
     */
    @Bean
    public Step partitionInterestManagerStep(
            JobRepository jobRepository,
            RangePartitioner rangePartitioner,
            PartitionHandler partitionHandler) {

        return new StepBuilder("partitionInterestManagerStep", jobRepository)
                .partitioner("minionStep", rangePartitioner)
                .partitionHandler(partitionHandler)
                .build();
    }

    // ==========================================================
    // JOB
    // ==========================================================

    @Bean
    public Job partitionedInterestJob(
            JobRepository jobRepository,
            Step loadInterestsStep,
            Step partitionInterestManagerStep) {

        return new JobBuilder("partitionedInterestJob", jobRepository)
                .start(loadInterestsStep)
                .next(partitionInterestManagerStep)
                .build();
    }
}
