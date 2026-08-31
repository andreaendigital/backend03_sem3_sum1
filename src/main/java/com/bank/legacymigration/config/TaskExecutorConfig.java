package com.bank.legacymigration.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
public class TaskExecutorConfig {

    private static final Logger log = LoggerFactory.getLogger(TaskExecutorConfig.class);

    /**
     * Executor del modelo MULTIHILO previo (concurrencia a nivel de chunk).
     * Pool parametrizable via 'batch.multihilo.threads' (default 3).
     * Para la Config A (monohilo) se ejecuta con --batch.multihilo.threads=1.
     */
    @Bean
    public AsyncTaskExecutor batchTaskExecutor(
            @Value("${batch.multihilo.threads:3}") int threads) {

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();

        executor.setCorePoolSize(threads);
        executor.setMaxPoolSize(threads);
        executor.setThreadNamePrefix("batch-thread-");
        // Hilos daemon: no impiden que la JVM termine al finalizar el batch.
        executor.setDaemon(true);
        executor.setWaitForTasksToCompleteOnShutdown(false);
        executor.initialize();

        log.info("[MULTIHILO] batchTaskExecutor inicializado con pool de {} hilos", threads);

        return executor;
    }

    /**
     * Executor del modelo de PARTICIONES.
     *
     * El tamano del pool se ajusta DINAMICAMENTE al gridSize configurado
     * (una particion = un worker = un hilo), de modo que las N particiones
     * puedan ejecutarse realmente en paralelo sin quedar en cola. Si el
     * gridSize crece, el pool crece con el.
     *
     * El gridSize se parametriza via 'batch.partition.grid-size' en
     * application.properties (default 4).
     */
    @Bean
    public AsyncTaskExecutor partitionTaskExecutor(
            @Value("${batch.partition.grid-size:4}") int gridSize) {

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();

        executor.setCorePoolSize(gridSize);
        executor.setMaxPoolSize(gridSize);
        executor.setThreadNamePrefix("partition-worker-");
        // Hilos daemon: no impiden que la JVM termine al finalizar el batch.
        executor.setDaemon(true);
        executor.setWaitForTasksToCompleteOnShutdown(false);
        executor.initialize();

        log.info("[PARTITION] partitionTaskExecutor inicializado con pool de {} hilos (gridSize)", gridSize);

        return executor;
    }
}
